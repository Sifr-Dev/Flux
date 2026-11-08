{
  lib,
  buildGoModule,
  fetchFromGitHub,
}:

buildGoModule rec {
  pname = "flux";
  version = "1.0.0";

  src = fetchFromGitHub {
    owner = "Sifr-Dev";
    repo = "Flux";
    tag = "v${version}";
    # NAR hash of the v1.0.0 tag tree. The tarball itself is
    # d1c01190fe56680750e430b03c97f7b0ac8c312f5a64a3ac255c4ab63e394885.
    hash = "sha256-7hABq5vKymgn75R9qiiCULTxV7xFGqANAlLNDAW11rE=";
  };

  # cmd/flux imports only the standard library. The franz-go requirement is
  # test-only (internal/broker's interoperability test), so the binary needs
  # no vendor tree.
  vendorHash = "sha256-I3PSLqoR4bNchtlVmAKc8tKZQs8Qhwau4fV+eIoe4H0=";

  subPackages = [ "cmd/flux" ];

  ldflags = [
    "-s"
    "-w"
    "-X github.com/Sifr-Dev/Flux/internal/cli.Version=${version}"
  ];

  # The full suite includes the franz-go interoperability test, which is not
  # vendored. Run the self-contained suites instead.
  doCheck = true;
  checkPhase = ''
    runHook preCheck
    go test ./internal/protocol ./internal/storage ./internal/record \
      ./internal/cli ./internal/client
    runHook postCheck
  '';

  meta = {
    description = "Single-node event streaming broker speaking the Kafka protocol";
    homepage = "https://github.com/Sifr-Dev/Flux";
    license = lib.licenses.mit;
    mainProgram = "flux";
    platforms = lib.platforms.linux;
    maintainers = with lib.maintainers; [ ];
  };
}
