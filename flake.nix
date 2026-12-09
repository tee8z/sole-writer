{
  description = "sole-writer development, property testing, mutation testing, and fuzzing shells";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/c555305170f8bdcc9d420912c04cdf3d6d61d08c";
    rust-overlay = {
      url = "github:oxalica/rust-overlay/3634862b2b099c01fad1fad1be7896458f22a279";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { nixpkgs, rust-overlay, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
      forSystems = nixpkgs.lib.genAttrs systems;
      packagesFor = system: import nixpkgs {
        inherit system;
        overlays = [ rust-overlay.overlays.default ];
      };
    in {
      devShells = forSystems (system:
        let
          pkgs = packagesFor system;
          rust = pkgs.rust-bin.stable."1.98.1".minimal.override {
            extensions = [ "clippy" "rustfmt" "llvm-tools-preview" ];
          };
          nightly = pkgs.rust-bin.nightly."2026-10-15".minimal.override {
            extensions = [ "llvm-tools-preview" ];
          };
        in {
          default = pkgs.mkShell {
            packages = with pkgs; [
              rust
              stdenv.cc
              pkg-config
              sqlite
              just
              cargo-mutants
              cargo-nextest
            ];
            shellHook = ''
              echo "sole-writer dev shell: run 'just check', 'just proptest', 'just mutants', or 'nix develop .#fuzz -c just fuzz'."
            '';
          };

          # Nightly toolchain + cargo-fuzz for libFuzzer targets under fuzz/.
          fuzz = pkgs.mkShell {
            packages = with pkgs; [
              nightly
              cargo-fuzz
              stdenv.cc
              pkg-config
              just
            ];
          };
        });
    };
}
