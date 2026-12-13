{
  description = "uncursed: a meta model in front of thor-router: context compaction, a log of every message, one tool over it";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
      systemOf = pkgs: pkgs.stdenv.hostPlatform.system;
    in
    {
      packages = forAll (pkgs: rec {
        uncursed = pkgs.rustPlatform.buildRustPackage {
          pname = "uncursed";
          version = (fromTOML (builtins.readFile ./Cargo.toml)).package.version;
          # only what cargo needs: target*/, result*, state and docs never reach the build
          src = pkgs.lib.fileset.toSource {
            root = ./.;
            fileset = pkgs.lib.fileset.unions [ ./Cargo.toml ./Cargo.lock ./src ./tests ./config.example.toml ];
          };
          cargoLock.lockFile = ./Cargo.lock;
          # in the nix build libsqlite3-sys links the system library
          nativeBuildInputs = [ pkgs.pkg-config pkgs.makeWrapper ];
          buildInputs = [ pkgs.sqlite ];
          # the tests run without UNCURSED_TOOLS: a nix build has no user namespaces to rely on, so the tests that
          # start a sandbox only say that they did not
          doCheck = true;
          # the model's tool needs its programs: the built binary finds them, unless the environment names others
          postInstall = ''
            install -Dm644 ${./config.example.toml} $out/share/uncursed/config.example.toml
            wrapProgram $out/bin/uncursed --set-default UNCURSED_TOOLS ${tools}
          '';
          meta = {
            description = "Meta model in front of an inference router: background context compaction, a log.md of every message, and one sandboxed tool over it";
            mainProgram = "uncursed";
            platforms = systems;
          };
        };
        # What the model's one tool runs with (src/sandbox.rs). bin/ is the /bin of a call and holds nothing else;
        # closure.txt names the store paths its programs need, one per line: they are bound read-only into the call.
        # bwrap starts the sandbox and stands outside bin/, so it is not visible inside.
        tools =
          let
            bin = pkgs.lib.getBin;
            closure = pkgs.closureInfo {
              rootPaths = map bin (with pkgs; [ bash coreutils gnugrep gnused gawk ripgrep jq python3 ]);
            };
          in
          # a directory of links: built here, never fetched and never sent to another machine
          pkgs.runCommandLocal "uncursed-tools" { } ''
            mkdir -p $out/bin
            ln -s ${bin pkgs.bash}/bin/bash $out/bin/sh
            for p in ${bin pkgs.coreutils}/bin/*; do ln -s "$p" $out/bin/; done
            for name in grep egrep fgrep; do
              if [ -e ${bin pkgs.gnugrep}/bin/$name ]; then ln -s ${bin pkgs.gnugrep}/bin/$name $out/bin/$name; fi
            done
            ln -s ${bin pkgs.gnused}/bin/sed $out/bin/sed
            ln -s ${bin pkgs.gawk}/bin/awk $out/bin/awk
            ln -s ${bin pkgs.ripgrep}/bin/rg $out/bin/rg
            ln -s ${bin pkgs.jq}/bin/jq $out/bin/jq
            ln -s ${bin pkgs.python3}/bin/python3 $out/bin/python3
            ln -s ${bin pkgs.bubblewrap}/bin/bwrap $out/bwrap
            # rg lists files in the order of their paths, not in the order its threads finish
            echo "--sort=path" > $out/ripgreprc
            sort ${closure}/store-paths > $out/closure.txt
          '';
        default = uncursed;
      });

      # uncursed [--cursed] [config.toml]
      apps = forAll (pkgs: {
        default = {
          type = "app";
          program = "${self.packages.${systemOf pkgs}.uncursed}/bin/uncursed";
          meta.description = "uncursed [--cursed] [config.toml]";
        };
      });

      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [ cargo rustc clippy rustfmt rust-analyzer nodejs curl jq sqlite ];
          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
          # cargo build and cargo test find the tool's programs where the built package finds them
          UNCURSED_TOOLS = "${self.packages.${systemOf pkgs}.tools}";
        };
      });

      checks = forAll (pkgs: {
        uncursed = self.packages.${systemOf pkgs}.uncursed;
      });
    };
}
