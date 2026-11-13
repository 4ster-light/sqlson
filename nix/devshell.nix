{ ... }:
{
  perSystem =
    { pkgs, toolchain, ... }:
    {
      devShells.default = pkgs.mkShell {
        name = "sqlson";
        packages = [
          toolchain
          pkgs.rust-analyzer
          pkgs.cargo-watch
        ];
        RUST_SRC_PATH = "${toolchain}/lib/rustlib/src/rust/library";
        shellHook = ''
          echo "sqlson dev shell: $(rustc --version) / $(cargo --version)"
        '';
      };
    };
}
