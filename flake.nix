{
  description = "sqlson - SQL over directories of CSV and Parquet files";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    # Shared curated systems list from nix-systems/default.
    systems.url = "github:nix-systems/default";
    flake-parts.url = "github:hercules-ci/flake-parts";
    crane.url = "github:ipetkov/crane";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    inputs:
    inputs.flake-parts.lib.mkFlake { inherit inputs; } {
      systems = import inputs.systems;

      imports = [
        ./nix/nixpkgs.nix
        ./nix/rust.nix
        ./nix/workspace.nix
        ./nix/package.nix
        ./nix/devshell.nix
        ./nix/checks.nix
      ];
    };
}
