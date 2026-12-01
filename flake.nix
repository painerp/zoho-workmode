{
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
      flake-utils,
      ...
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs { inherit system overlays; };

        rust-toolchain = pkgs.rust-bin.stable.latest.default.override {
          extensions = [
            "rust-src"
            "clippy"
          ];
        };

        workmode = pkgs.rustPlatform.buildRustPackage {
          pname = "workmode";
          version = "0.1.0";

          src = ./.;

          cargoLock = {
            lockFile = ./Cargo.lock;
          };

          nativeBuildInputs = [
            rust-toolchain
            pkgs.pkg-config
          ];
          buildInputs = [ pkgs.aws-lc ];
          nativeCheckInputs = [
            pkgs.cacert
            pkgs.dbus
          ];

          meta = with pkgs.lib; {
            description = "Zoho Cliq check-in, presence and work hours daemon";
            license = licenses.mit;
            mainProgram = "workmode";
          };
        };
      in
      {
        packages = {
          default = workmode;
          inherit workmode;
        };

        devShells.default = pkgs.mkShell {
          buildInputs = [ rust-toolchain ];
          RUST_SRC_PATH = "${rust-toolchain}/lib/rustlib/src/rust";
        };
      }
    );
}
