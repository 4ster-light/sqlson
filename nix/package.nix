# The CLI binary. A virtual workspace has no root package, so install the
# built binary explicitly rather than relying on `cargo install`.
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
      packages =
        let
          sqlson = craneLib.buildPackage (
            commonArgs
            // {
              inherit cargoArtifacts;
              pname = "sqlson";
              cargoBuildFlags = [
                "--package"
                "sqlson-cli"
              ];
              doCheck = false;
              installPhase = ''
                runHook preInstall
                mkdir -p $out/bin
                install -m755 target/release/sqlson $out/bin/sqlson
                runHook postInstall
              '';
              meta = {
                description = "Query directories of CSV and Parquet files with SQL";
                mainProgram = "sqlson";
              };
            }
          );
        in
        {
          default = sqlson;
          inherit sqlson;
        };
    };
}
