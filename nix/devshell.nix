_: {
  perSystem =
    { pkgs, toolchain, ... }:
    {
      devShells.default = pkgs.mkShell {
        name = "sqlson";
        packages = [
          toolchain
          pkgs.rust-analyzer
          pkgs.cargo-watch
          pkgs.cargo-deny
          pkgs.cargo-audit
          pkgs.cargo-nextest
          pkgs.just
          pkgs.nixfmt
          pkgs.statix
          pkgs.deadnix
          pkgs.actionlint
          pkgs.markdownlint-cli2
        ];
        RUST_SRC_PATH = "${toolchain}/lib/rustlib/src/rust/library";
        shellHook = ''
          echo "sqlson dev shell: $(rustc --version) / $(cargo --version)"
        '';
      };
    };
}
