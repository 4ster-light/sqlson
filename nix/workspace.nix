# Shared source filter and dependency build used by packages and checks.
{ ... }:
{
  perSystem =
    { craneLib, ... }:
    let
      src = craneLib.cleanCargoSource (craneLib.path ../.);
      # Cargo.toml is the single source of truth for the workspace version.
      cargoToml = builtins.fromTOML (builtins.readFile ../Cargo.toml);
      version = cargoToml.workspace.package.version;
      commonArgs = {
        inherit src version;
        pname = "sqlson";
        strictDeps = true;
        nativeBuildInputs = [ ];
      };
    in
    {
      _module.args.commonArgs = commonArgs;
      _module.args.cargoArtifacts = craneLib.buildDepsOnly commonArgs;
    };
}
