# Toolchain selection comes from rust-toolchain.toml so `nix develop` and
# rustup agree on one source of truth.
{ inputs, ... }:
{
  perSystem =
    { pkgs, ... }:
    let
      toolchain = pkgs.rust-bin.fromRustupToolchainFile ../rust-toolchain.toml;
      craneLib = (inputs.crane.mkLib pkgs).overrideToolchain toolchain;
    in
    {
      _module.args = {
        inherit toolchain craneLib;
      };
    };
}
