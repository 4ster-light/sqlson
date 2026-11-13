# Shared source filter and dependency build used by packages and checks.
{ ... }:
{
  perSystem =
    { craneLib, ... }:
    let
      src = craneLib.cleanCargoSource (craneLib.path ../.);
      commonArgs = {
        inherit src;
        pname = "sqlson";
        version = "0.1.0";
        strictDeps = true;
        nativeBuildInputs = [ ];
      };
    in
    {
      _module.args.commonArgs = commonArgs;
      _module.args.cargoArtifacts = craneLib.buildDepsOnly commonArgs;
    };
}
