{
  description = "Composable, statically typed actor behavior primitives";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    utils.url = "github:numtide/flake-utils";
    crane.url = "github:ipetkov/crane";
    fenix = {
      url = "github:nix-community/fenix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    advisory-db = {
      url = "github:rustsec/advisory-db";
      flake = false;
    };
  };

  outputs = { self, nixpkgs, utils, crane, fenix, advisory-db, ... }:
    utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        rustToolchain = fenix.packages.${system}.fromToolchainFile {
          file = ./rust-toolchain.toml;
          sha256 = "sha256-zm3dyIY2T414ZRR3EhLOvptzG6gta4WZUcawzMUWtqI=";
        };
        fuzzToolchain = fenix.packages.${system}.latest.withComponents [
          "cargo"
          "rustc"
          "rust-src"
          "rust-std"
          "llvm-tools-preview"
        ];
        fuzzRunner = pkgs.writeShellApplication {
          name = "bombay-behavior-fuzz";
          runtimeInputs = [ fuzzToolchain pkgs.cargo-fuzz ];
          text = ''
            fuzz_manifest="crates/behavior-testkit/fuzz/Cargo.toml"
            if [[ ! -f "$fuzz_manifest" ]]; then
              echo "run this command from the bombay-behavior repository root" >&2
              exit 2
            fi
            cd "$(dirname "$fuzz_manifest")"
            cargo metadata --locked --format-version 1 >/dev/null
            exec cargo fuzz "$@"
          '';
        };
        coverageRunner = pkgs.writeShellApplication {
          name = "bombay-behavior-coverage";
          runtimeInputs = [ rustToolchain pkgs.cargo-llvm-cov ];
          text = ''
            if [[ ! -f Cargo.toml || ! -d crates/actors ]]; then
              echo "run this command from the bombay-behavior repository root" >&2
              exit 2
            fi
            exec cargo llvm-cov --workspace --lib --tests --locked "$@"
          '';
        };
        craneLib = (crane.mkLib pkgs).overrideToolchain (_: rustToolchain);
        src = pkgs.lib.fileset.toSource {
          root = ./.;
          fileset = pkgs.lib.fileset.unions [
            (craneLib.fileset.commonCargoSources ./.)
            ./.cargo/mutants.toml
            ./.config/nextest.toml
            ./LICENSE-APACHE
            ./LICENSE-MIT
            ./README.md
            ./flake.nix
            ./rust-toolchain.toml
            ./taplo.toml
            ./deny.toml
            ./.github/pages-index.html
            ./.github/workflows
            ./crates/actors/LICENSE-APACHE
            ./crates/actors/LICENSE-MIT
            ./crates/actors/README.md
            ./crates/behavior/LICENSE-APACHE
            ./crates/behavior/LICENSE-MIT
            ./crates/behavior/README.md
            ./crates/behavior-macros/LICENSE-APACHE
            ./crates/behavior-macros/LICENSE-MIT
            ./crates/behavior-macros/README.md
            ./crates/behavior-macros/tests/fixtures/Cargo.toml
            ./crates/behavior-macros/tests/fixtures/Cargo.lock
            ./crates/behavior-testkit/fuzz/Cargo.toml
            ./crates/behavior-testkit/fuzz/Cargo.lock
            ./tests/interpreter-contract/Cargo.toml
            ./tests/interpreter-contract/Cargo.lock
            ./docs
            ./nix/references.sh
            (pkgs.lib.fileset.fileFilter (file: file.hasExt "py" || file.hasExt "sh") ./scripts)
            (pkgs.lib.fileset.maybeMissing ./mutants-baseline.json)
            ./mutants/actors
          ];
        };
        commonArgs = {
          inherit src;
          strictDeps = true;
          preFixup = ''
            source ${./nix/references.sh}
          '';
        };
        cargoArtifacts = craneLib.buildDepsOnly commonArgs;

        # Ceiling-split form of the `mutants` campaign: one derivation per
        # shard, each running the full campaign argument set with its own
        # baseline run. All shards share the same arguments and denominator,
        # and use round-robin distribution so shards finish at similar times.
        mkMutantsShard = k:
          craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-mutants-shard${toString k}";
            nativeBuildInputs = [ pkgs.cargo-mutants pkgs.cargo-nextest ];
            buildPhaseCargoCommand = ''
              set -o pipefail
              CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
              PROPTEST_CASES=64 cargo mutants \
                --package bombay-behavior \
                --test-package bombay-behavior \
                --test-package bombay-behavior-testkit \
                --test-tool nextest --no-shuffle --colors never \
                --minimum-test-timeout 180 \
                --sharding round-robin \
                --shard ${toString k}/8 \
                --output "$out" -- --profile mutants || true
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });

        actorMutationCampaigns = {
          actor_foundations = "crates/actors/src/{activation.rs,inputs.rs,retention.rs,runtime_address.rs,shutdown.rs,termination.rs,protocol/**/*.rs,composition/**/*.rs}";
          circuit_breaker = "crates/actors/src/routing/circuit_breaker/**/*.rs";
          dynamic_directory = "crates/actors/src/templates/supervisor/directory/**/*.rs";
          fifo_pool = "crates/actors/src/templates/pool/queue/**/*.rs";
          fixed_roster_core = "crates/actors/src/templates/supervisor/roster/{*.rs,restart/**/*.rs}";
          fixed_roster_proxy_shutdown = "crates/actors/src/templates/supervisor/roster/{proxy,shutdown}/**/*.rs";
          fixed_roster_recovery = "crates/actors/src/templates/supervisor/roster/recovery/**/*.rs";
          keyed_pool = "crates/actors/src/templates/pool/router/**/*.rs";
          pool_worker = "crates/actors/src/templates/{pool/fair_queue,pool/dwell,pool/lifecycle,pool/worker,restart}.rs";
          proxy_support = "crates/actors/src/templates/proxy/{effects.rs,operation.rs,protocol.rs,state.rs,worker/**/*.rs}";
          pub_sub = "crates/actors/src/discovery/pub_sub.rs";
          routing_limits = "crates/actors/src/routing/{batcher,rate_limiter}.rs";
          template_foundations = "crates/actors/src/templates/{capacity.rs,diagnostic.rs,drain.rs,proxy_creation.rs,roster.rs,schedule.rs,pool/admission.rs,pool/assignment.rs,pool/customer.rs,pool/mod.rs,pool/policy.rs,pool/shutdown.rs,supervisor/mod.rs,worker/initialization.rs,worker/limit.rs,worker/mod.rs,worker/roster.rs}";
          time_stash_lifecycle = "crates/actors/src/{time,stash,lifecycle}/**/*.rs";
          worker_preparation = "crates/actors/src/templates/worker/preparation.rs";
        };

        shardedActorMutationCampaigns = {
          stable_proxy = "crates/actors/src/templates/proxy/mod.rs";
        };

        allActorMutationCampaigns = actorMutationCampaigns // shardedActorMutationCampaigns;

        mkProxyMutantsShard = k:
          craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-mutants-proxy-shard${toString k}";
            nativeBuildInputs = [ pkgs.cargo-mutants pkgs.cargo-nextest ];
            buildPhaseCargoCommand = ''
              set -o pipefail
              CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
              PROPTEST_CASES=64 cargo mutants \
                --package bombay-behavior-actors \
                --test-package bombay-behavior-actors \
                --test-package bombay-behavior-testkit \
                --test-tool nextest --no-shuffle --colors never \
                --minimum-test-timeout 180 \
                -f ${pkgs.lib.escapeShellArg shardedActorMutationCampaigns.stable_proxy} -F '.' \
                --sharding round-robin \
                --shard ${toString k}/3 \
                --output "$out" -- --profile mutants || true
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });

        mkActorMutants = campaign: file:
          craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-mutants-actor-${campaign}";
            nativeBuildInputs = [ pkgs.cargo-mutants pkgs.cargo-nextest ];
            buildPhaseCargoCommand = ''
              set -euo pipefail
              CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
              PROPTEST_CASES=64 cargo mutants \
                --package bombay-behavior-actors \
                --test-package bombay-behavior-actors \
                --test-package bombay-behavior-testkit \
                --test-tool nextest --no-shuffle --colors never \
                --minimum-test-timeout 180 \
                -f ${pkgs.lib.escapeShellArg file} -F '.' \
                --output "$out" -- --profile mutants || true
              cargo run --release -p behavior-mutants-gate -- \
                check "$out/mutants.out" "$PWD/mutants/actors/${campaign}.json" \
                | tee "$out/mutants-gate-report.txt"
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });

        actorMutantPackages = pkgs.lib.mapAttrs'
          (campaign: file: pkgs.lib.nameValuePair "mutants-actor-${campaign}" (mkActorMutants campaign file))
          allActorMutationCampaigns;
      in {
        checks = {
          bombay-behavior-output-references = pkgs.runCommand "bombay-behavior-output-references"
            ({
              nativeBuildInputs = [
                pkgs.bash pkgs.coreutils pkgs.findutils pkgs.gnugrep pkgs.unixtools.locale
              ];
              inherit (commonArgs) preFixup;
            } // pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
              LOCALE_ARCHIVE = "${pkgs.glibcLocales}/lib/locale/locale-archive";
            })
            ''
              bash ${src}/scripts/test_references.sh ${src}/nix/references.sh
              mkdir "$out"
            '';
          bombay-behavior = craneLib.buildPackage (commonArgs // {
            inherit cargoArtifacts;
            # Nextest and the doctest derivation own the test runs.
            doCheck = false;
          });
          bombay-behavior-nextest = craneLib.cargoNextest (commonArgs // {
            inherit cargoArtifacts;
            cargoNextestExtraArgs = "--workspace --all-features";
          });
          bombay-behavior-nextest-default = craneLib.cargoNextest (commonArgs // {
            inherit cargoArtifacts;
            cargoNextestExtraArgs = "--workspace";
          });
          bombay-behavior-clippy = craneLib.cargoClippy (commonArgs // {
            inherit cargoArtifacts;
            cargoClippyExtraArgs = "--workspace --all-targets --all-features";
          });
          bombay-behavior-doc = craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-doc";
            nativeBuildInputs = [ pkgs.git pkgs.mdbook pkgs.python3 ];
            buildPhaseCargoCommand = ''
              export RUSTDOCFLAGS="-D warnings"
              cargo doc -p bombay-behavior -p bombay-behavior-actors --no-deps
              mdbook build docs
              cp .github/pages-index.html target/doc/index.html
              python3 -m unittest scripts/test_check_published_docs.py
              python3 scripts/check_published_docs.py target/doc
              python3 -m unittest scripts/test_check_rustdoc_imports.py
              python3 scripts/check_rustdoc_imports.py
              python3 -m unittest scripts/test_check_rustdoc_error_codes.py
              python3 scripts/check_rustdoc_error_codes.py
              python3 -m unittest scripts/test_check_assertion_effects.py
              python3 scripts/check_assertion_effects.py
              python3 -m unittest scripts/test_check_release_metadata.py
              python3 scripts/check_release_metadata.py
              python3 -m unittest scripts/test_verify_published_packages.py
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });
          bombay-behavior-doctest = craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-doctest";
            nativeBuildInputs = [ pkgs.python3 ];
            buildPhaseCargoCommand = ''
              cargo test --workspace --doc
              python3 - <<'PY'
              from pathlib import Path
              from scripts.check_rustdoc_error_codes import libraries
              import os, subprocess
              artifacts = libraries()
              dep_dir = artifacts["behavior"].parent
              if dep_dir.name != "deps":
                  dep_dir /= "deps"
              env = os.environ.copy()
              env["CARGO_MANIFEST_DIR"] = str(Path("crates/behavior").resolve())
              env["CARGO_PKG_NAME"] = "bombay-behavior"
              subprocess.run(
                  [
                      "rustdoc", "--test", "--edition=2024", "README.md",
                      "-L", f"dependency={dep_dir}",
                      "--extern", f"behavior={artifacts['behavior']}",
                      "--extern", f"behavior_actors={artifacts['behavior_actors']}",
                  ],
                  env=env,
                  check=True,
              )
              PY
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });
          bombay-behavior-fmt = craneLib.cargoFmt {
            inherit src;
            inherit (commonArgs) preFixup;
          };
          bombay-behavior-toml-fmt = craneLib.taploFmt {
            src = pkgs.lib.sources.sourceFilesBySuffices src [ ".toml" ];
            inherit (commonArgs) preFixup;
          };
          bombay-behavior-audit = craneLib.cargoAudit {
            inherit src advisory-db;
            cargoAuditExtraArgs = "--deny unsound";
            inherit (commonArgs) preFixup;
          };
          bombay-behavior-deny = craneLib.cargoDeny {
            inherit src;
            inherit (commonArgs) preFixup;
          };
          bombay-behavior-package = craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-package";
            buildPhaseCargoCommand =
              "BOMBAY_PACKAGE_MODE=list bash scripts/check_published_packages.sh";
            doInstallCargoArtifacts = false;
            doCheck = false;
          });
        };

        packages = actorMutantPackages // {
          default = craneLib.buildPackage (commonArgs // { inherit cargoArtifacts; });
          fuzz = fuzzRunner;
          coverage = coverageRunner;

          # Expensive on-demand lane. The gate rejects survivors, timeouts,
          # incomplete runs, and per-function viability regressions. Keep it
          # outside `nix flake check`.
          mutants = craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-mutants";
            nativeBuildInputs = [ pkgs.cargo-mutants pkgs.cargo-nextest ];
            buildPhaseCargoCommand = ''
              set -o pipefail
              CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
              PROPTEST_CASES=64 cargo mutants \
                --package bombay-behavior \
                --test-package bombay-behavior \
                --test-package bombay-behavior-testkit \
                --test-tool nextest --no-shuffle --colors never \
                --minimum-test-timeout 180 \
                --output "$out" -- --profile mutants || true
              cargo run --release -p behavior-mutants-gate -- \
                check "$out/mutants.out" "$PWD/mutants-baseline.json" \
                | tee "$out/mutants-gate-report.txt"
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });

          mutants-shard0 = mkMutantsShard 0;
          mutants-shard1 = mkMutantsShard 1;
          mutants-shard2 = mkMutantsShard 2;
          mutants-shard3 = mkMutantsShard 3;
          mutants-shard4 = mkMutantsShard 4;
          mutants-shard5 = mkMutantsShard 5;
          mutants-shard6 = mkMutantsShard 6;
          mutants-shard7 = mkMutantsShard 7;

          mutants-proxy-shard0 = mkProxyMutantsShard 0;
          mutants-proxy-shard1 = mkProxyMutantsShard 1;
          mutants-proxy-shard2 = mkProxyMutantsShard 2;

          # Seeder for the reviewed per-function viability ratchet. Copy the
          # emitted baseline into the repository only after reviewing every
          # survivor, timeout, and zero-viable function.
          mutants-sweep = craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-mutants-sweep";
            nativeBuildInputs = [ pkgs.cargo-mutants pkgs.cargo-nextest ];
            buildPhaseCargoCommand = ''
              CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
              PROPTEST_CASES=64 cargo mutants \
                --package bombay-behavior \
                --test-package bombay-behavior \
                --test-package bombay-behavior-testkit \
                --test-tool nextest --no-shuffle --colors never \
                --minimum-test-timeout 180 \
                --output "$out" -- --profile mutants || true
              cargo run --release -p behavior-mutants-gate -- \
                emit-baseline "$out/mutants.out" > "$out/mutants-baseline.json"
              cp -f "$out/mutants.out/missed.txt" "$out/missed.txt" 2>/dev/null || true
              cp -f "$out/mutants.out/timeout.txt" "$out/timeout.txt" 2>/dev/null || true
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });

          # On-demand aggregate check across all actor mutation campaigns.
          mutants-actors = craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-actors-mutants";
            nativeBuildInputs = [ pkgs.cargo-mutants pkgs.cargo-nextest ];
            buildPhaseCargoCommand = ''
              set -euo pipefail
              mkdir -p "$out"
              run_actor_campaign() {
                campaign="$1"
                file="$2"
                CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
                PROPTEST_CASES=64 cargo mutants \
                  --package bombay-behavior-actors \
                  --test-package bombay-behavior-actors \
                  --test-package bombay-behavior-testkit \
                  --test-tool nextest --no-shuffle --colors never \
                  --minimum-test-timeout 180 \
                  -f "$file" -F '.' \
                  --output "$out/$campaign" -- --profile mutants || true
                cargo run --release -p behavior-mutants-gate -- \
                  check "$out/$campaign/mutants.out" \
                  "$PWD/mutants/actors/$campaign.json" \
                  | tee "$out/$campaign/mutants-gate-report.txt"
              }
              ${pkgs.lib.concatStringsSep "\n              " (
                pkgs.lib.mapAttrsToList
                  (campaign: file: "run_actor_campaign ${campaign} ${pkgs.lib.escapeShellArg file}")
                  allActorMutationCampaigns
              )}
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });

          # Seeder for all actor mutation baselines under `mutants/actors/*.json`.
          mutants-actors-sweep = craneLib.mkCargoDerivation (commonArgs // {
            inherit cargoArtifacts;
            pnameSuffix = "-actors-mutants-sweep";
            nativeBuildInputs = [ pkgs.cargo-mutants pkgs.cargo-nextest ];
            buildPhaseCargoCommand = ''
              set -euo pipefail
              mkdir -p "$out/mutants/actors"
              seed_actor_campaign() {
                campaign="$1"
                file="$2"
                CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
                PROPTEST_CASES=64 cargo mutants \
                  --package bombay-behavior-actors \
                  --test-package bombay-behavior-actors \
                  --test-package bombay-behavior-testkit \
                  --test-tool nextest --no-shuffle --colors never \
                  --minimum-test-timeout 180 \
                  -f "$file" -F '.' \
                  --output "$out/$campaign" -- --profile mutants || true
                cargo run --release -p behavior-mutants-gate -- \
                  emit-baseline "$out/$campaign/mutants.out" \
                  > "$out/mutants/actors/$campaign.json"
                cp -f "$out/$campaign/mutants.out/missed.txt" "$out/$campaign/missed.txt" 2>/dev/null || true
                cp -f "$out/$campaign/mutants.out/timeout.txt" "$out/$campaign/timeout.txt" 2>/dev/null || true
              }
              ${pkgs.lib.concatStringsSep "\n              " (
                pkgs.lib.mapAttrsToList
                  (campaign: file: "seed_actor_campaign ${campaign} ${pkgs.lib.escapeShellArg file}")
                  allActorMutationCampaigns
              )}
            '';
            doInstallCargoArtifacts = false;
            doCheck = false;
          });
        };

        devShells.default = craneLib.devShell {
          checks = self.checks.${system};
          packages = with pkgs; [ cargo-audit cargo-deny cargo-llvm-cov cargo-mutants cargo-nextest taplo ];
        };
        devShells.fuzz = pkgs.mkShell {
          packages = [ fuzzToolchain pkgs.cargo-fuzz ];
        };
      });
}
