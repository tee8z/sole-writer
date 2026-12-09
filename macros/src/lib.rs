//! Procedural macros for `sole-writer`.

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::{
    parse::{Parse, ParseStream},
    parse_macro_input,
    visit_mut::{self, VisitMut},
    Expr, ExprField, ExprPath, FnArg, Ident, Item, ItemFn, Member, Token,
};

struct WriteArgs {
    db: Option<Expr>,
    conn: Ident,
    now: Option<Ident>,
}

impl Parse for WriteArgs {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut db: Option<Expr> = None;
        let mut positionals: Vec<Ident> = Vec::new();

        while !input.is_empty() {
            // Check for `db = <expr>`
            if input.peek(Ident) && input.peek2(Token![=]) {
                let key: Ident = input.parse()?;
                if key != "db" {
                    return Err(syn::Error::new(
                        key.span(),
                        "expected `db = <expr>`, or a positional binding like `conn` or `conn, now`",
                    ));
                }
                if db.is_some() {
                    return Err(syn::Error::new(key.span(), "duplicate `db = ...` argument"));
                }
                let _eq: Token![=] = input.parse()?;
                db = Some(input.parse()?);
            } else {
                let ident: Ident = input.parse()?;
                positionals.push(ident);
            }

            if input.peek(Token![,]) {
                let _comma: Token![,] = input.parse()?;
            } else if !input.is_empty() {
                return Err(input.error("expected `,` between arguments"));
            }
        }

        let mut iter = positionals.into_iter();
        let conn = iter.next().ok_or_else(|| {
            syn::Error::new(
                Span::call_site(),
                "#[sole_writer::write] requires a connection binding, e.g. #[sole_writer::write(conn)] or #[sole_writer::write(conn, now)]",
            )
        })?;
        let now = iter.next();
        if let Some(extra) = iter.next() {
            return Err(syn::Error::new(
                extra.span(),
                "#[sole_writer::write] accepts at most two bindings (`conn` and optional `now`)",
            ));
        }

        Ok(Self { db, conn, now })
    }
}

/// Rewrites `self.<field>` accesses inside the write body to hoisted local clones so the
/// body can move cleanly into the sole-writer task's `'static` closure.
struct SelfFieldHoister {
    hoisted: Vec<(Ident, Ident)>,
}

impl SelfFieldHoister {
    fn new() -> Self {
        Self {
            hoisted: Vec::new(),
        }
    }

    fn hoist_field(&mut self, field: &Ident) -> Ident {
        if let Some((_, local)) = self.hoisted.iter().find(|(existing, _)| existing == field) {
            return Ident::new(&local.to_string(), field.span());
        }
        let local = format_ident!("__sole_writer_field_{field}", span = field.span());
        self.hoisted.push((field.clone(), local.clone()));
        local
    }
}

impl VisitMut for SelfFieldHoister {
    fn visit_expr_mut(&mut self, expr: &mut Expr) {
        if let Expr::Field(ExprField {
            base,
            member: Member::Named(field),
            ..
        }) = expr
        {
            if let Expr::Path(ExprPath {
                qself: None, path, ..
            }) = base.as_ref()
            {
                if path.is_ident("self") {
                    let local = self.hoist_field(field);
                    *expr = syn::parse_quote!(#local);
                    return;
                }
            }
        }
        visit_mut::visit_expr_mut(self, expr);
    }

    // Do not rewrite `self.<field>` inside nested items that define their own scope.
    fn visit_item_mut(&mut self, item: &mut Item) {
        match item {
            Item::Fn(_) | Item::Impl(_) | Item::Trait(_) | Item::Mod(_) => {}
            _ => visit_mut::visit_item_mut(self, item),
        }
    }
}

fn has_self_receiver(func: &ItemFn) -> bool {
    func.sig
        .inputs
        .first()
        .is_some_and(|arg| matches!(arg, FnArg::Receiver(_)))
}

fn expand_write(args: WriteArgs, mut func: ItemFn) -> syn::Result<TokenStream2> {
    if func.sig.asyncness.is_none() {
        return Err(syn::Error::new(
            func.sig.fn_token.span,
            "#[sole_writer::write] can only be applied to an `async fn`",
        ));
    }

    let has_self = has_self_receiver(&func);
    let db_expr: Expr = match args.db {
        Some(expr) => expr,
        None if has_self => syn::parse_quote!(self.db),
        None => {
            return Err(syn::Error::new(
                func.sig.ident.span(),
                "#[sole_writer::write] on a free function requires `db = <expr>`, e.g. #[sole_writer::write(db = db, conn)]",
            ));
        }
    };

    let mut hoister = SelfFieldHoister::new();
    if has_self {
        hoister.visit_block_mut(&mut func.block);
    }

    let hoist_stmts: Vec<TokenStream2> = hoister
        .hoisted
        .iter()
        .map(|(field, local)| {
            quote! {
                let #local = ::core::clone::Clone::clone(&self.#field);
            }
        })
        .collect();

    let conn = args.conn;
    let now_pat: TokenStream2 = match args.now {
        Some(now) => quote!(#now),
        None => quote!(_),
    };
    let wrapped_body: TokenStream2 = match func.block.stmts.as_slice() {
        [syn::Stmt::Expr(expr, None)] if !is_result_constructor_or_control(expr) => {
            quote!({ ::core::result::Result::Ok((#expr)?) })
        }
        _ => {
            let body = &func.block;
            quote!(#body)
        }
    };
    let attrs = &func.attrs;
    let vis = &func.vis;
    let sig = &func.sig;

    Ok(quote! {
        #(#attrs)*
        #vis #sig {
            #(#hoist_stmts)*
            (#db_expr)
                .write(move |#conn, #now_pat| ::std::boxed::Box::pin(async move #wrapped_body))
                .await
        }
    })
}

fn is_result_constructor_or_control(expr: &Expr) -> bool {
    match expr {
        Expr::Return(_) => true,
        Expr::Call(call) => {
            if let Expr::Path(path) = call.func.as_ref() {
                path.path
                    .segments
                    .last()
                    .is_some_and(|seg| seg.ident == "Ok" || seg.ident == "Err")
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Runs an `async fn` body inside a single transaction on the sole writer without spelling
/// out a `WriteCommand` enum, `oneshot` channel, `transact(...)`, or `Box::pin`.
///
/// # Syntax
///
/// - `#[sole_writer::write(conn)]` — routes through `self.db`, binding `conn: &mut SqliteConnection`.
/// - `#[sole_writer::write(conn, now)]` — also binds `now: OffsetDateTime` (the writer's clock).
/// - `#[sole_writer::write(db = self.writer, conn, now)]` — uses a custom target expression
///   (`Database` or `MutationSender`); required on free functions without `&self`.
///
/// Any `self.<field>` referenced in the body (such as `self.items` or `self.audit`) is
/// automatically cloned before moving into the sole-writer closure, so methods stay clean
/// even across multi-store atomic transactions.
#[proc_macro_attribute]
pub fn write(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as WriteArgs);
    let func = parse_macro_input!(item as ItemFn);
    match expand_write(args, func) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expand(attr: TokenStream2, item: TokenStream2) -> syn::Result<String> {
        let args: WriteArgs = syn::parse2(attr)?;
        let func: ItemFn = syn::parse2(item)?;
        Ok(expand_write(args, func)?.to_string())
    }

    #[test]
    fn rejects_invalid_attribute_arguments() {
        let missing = syn::parse2::<WriteArgs>(quote!()).err().unwrap();
        assert!(missing
            .to_string()
            .contains("requires a connection binding"));

        let unknown_key = syn::parse2::<WriteArgs>(quote!(writer = self.db, conn))
            .err()
            .unwrap();
        assert!(unknown_key.to_string().contains("expected `db = <expr>`"));

        let duplicate_db = syn::parse2::<WriteArgs>(quote!(db = self.a, db = self.b, conn))
            .err()
            .unwrap();
        assert!(duplicate_db.to_string().contains("duplicate `db = ...`"));

        let missing_comma = syn::parse2::<WriteArgs>(quote!(conn now)).err().unwrap();
        assert!(missing_comma.to_string().contains("expected `,`"));

        let too_many = syn::parse2::<WriteArgs>(quote!(conn, now, extra))
            .err()
            .unwrap();
        assert!(too_many.to_string().contains("at most two bindings"));
    }

    #[test]
    fn rejects_non_async_and_free_fn_without_db() {
        let sync_err = expand(
            quote!(conn),
            quote!(
                fn create(&self) -> Result<(), DbError> {
                    Ok(())
                }
            ),
        )
        .unwrap_err();
        assert!(sync_err.to_string().contains("`async fn`"));

        let free_err = expand(
            quote!(conn),
            quote!(
                async fn create() -> Result<(), DbError> {
                    Ok(())
                }
            ),
        )
        .unwrap_err();
        assert!(free_err.to_string().contains("requires `db = <expr>`"));
    }

    #[test]
    fn deduplicates_hoisted_fields_and_preserves_nested_items() {
        let out = expand(
            quote!(conn, now),
            quote!(
                async fn run(&self) -> Result<(), DbError> {
                    struct Helper;
                    impl Helper {
                        fn inner(&self) {
                            let _ = self.items;
                        }
                    }
                    self.items.first(conn, now).await?;
                    self.items.second(conn).await?;
                    Ok(())
                }
            ),
        )
        .unwrap();
        assert_eq!(out.matches("let __sole_writer_field_items =").count(), 1);
        assert!(out.contains("let _ = self . items ;"));
        assert!(out.contains("__sole_writer_field_items . first"));
        assert!(out.contains("__sole_writer_field_items . second"));
    }

    #[test]
    fn wraps_single_expression_except_result_constructors_and_return() {
        let wrapped = expand(
            quote!(conn),
            quote!(
                async fn rename(&self) -> Result<(), DbError> {
                    self.items.rename(conn).await
                }
            ),
        )
        .unwrap();
        assert!(wrapped.contains("Result :: Ok (("));

        for body in [
            quote!(Ok(())),
            quote!(Err(DbError::Oops)),
            quote!(return Ok(())),
        ] {
            let direct = expand(
                quote!(conn),
                quote!(
                    async fn f(&self) -> Result<(), DbError> {
                        #body
                    }
                ),
            )
            .unwrap();
            assert!(
                !direct.contains("Result :: Ok (("),
                "should not double-wrap `{body}`: {direct}"
            );
        }

        // Indirect call `(make_res)()` is not `Ok`/`Err`, so it gets wrapped.
        let indirect = expand(
            quote!(conn),
            quote!(
                async fn f(&self) -> Result<(), DbError> {
                    (make_res)()
                }
            ),
        )
        .unwrap();
        assert!(indirect.contains("Result :: Ok (("));
    }
}
