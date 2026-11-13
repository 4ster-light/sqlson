# CI is `nix flake check`: formatting, lints as errors, and the test suite.
{ ... }:
{
  perSystem =
    {
      craneLib,
      cargoArtifacts,
      commonArgs,
      ...
    }:
    {
      checks = {
        fmt = craneLib.cargoFmt { inherit (commonArgs) src; };

        clippy = craneLib.cargoClippy (
          commonArgs
          // {
            inherit cargoArtifacts;
            cargoClippyExtraArgs = "--all-targets --all-features -- -D warnings";
          }
        );

        test = craneLib.cargoTest (
          commonArgs
          // {
            inherit cargoArtifacts;
            cargoTestExtraArgs = "--workspace";
          }
        );
      };
    };
}
