# CI is `nix flake check`: formatting, lints as errors, docs, tests, and package build.
_: {
  perSystem =
    {
      self',
      pkgs,
      craneLib,
      cargoArtifacts,
      commonArgs,
      ...
    }:
    {
      checks = {
        fmt = craneLib.cargoFmt {
          inherit (commonArgs) src pname version;
        };

        clippy = craneLib.cargoClippy (
          commonArgs
          // {
            inherit cargoArtifacts;
            cargoClippyExtraArgs = "--all-targets --all-features -- -D warnings";
          }
        );

        doc = craneLib.cargoDoc (
          commonArgs
          // {
            inherit cargoArtifacts;
            RUSTDOCFLAGS = "-D warnings";
            cargoDocExtraArgs = "--workspace --no-deps";
          }
        );

        test = craneLib.cargoTest (
          commonArgs
          // {
            inherit cargoArtifacts;
            cargoTestExtraArgs = "--workspace";
          }
        );

        nix-lint =
          pkgs.runCommand "sqlson-nix-lint"
            {
              nativeBuildInputs = [
                pkgs.nixfmt
                pkgs.statix
                pkgs.deadnix
              ];
            }
            ''
              nixfmt --check ${../flake.nix} ${../nix}/*.nix
              statix check ${../flake.nix}
              statix check ${../nix}
              deadnix --fail ${../flake.nix} ${../nix}
              touch $out
            '';

        # Building the CLI package here makes `nix flake check` cover the
        # install path as well as the test suite.
        package = self'.packages.default;
      };
    };
}
