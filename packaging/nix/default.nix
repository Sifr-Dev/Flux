{
  lib,
  buildGoModule,
  fetchFromGitHub,
}:

buildGoModule rec {
  pname = "flux";
  version = "0.1.0";

  src = fetchFromGitHub {
    owner = "Sifr-Dev";
    repo = "Flux";
    tag = "v${version}";
    # NAR hash of the v0.1.0 tag tree. The tarball itself is
    # 10b9c420bde90c7b49179ff0f10d494591897577ca7e6939a9f4903c2884a3ab.
    hash = "sha256-qGg6TW7P3VIIsoKCeoQoAHmp0UbWRIBUmtErSw8FH2Q=";
  };

  # cmd/flux imports only the standard library. The franz-go requirement is
  # test-only (internal/broker's interoperability test), so the binary needs
  # no vendor tree.
  vendorHash = "sha256-I3PSLqoR4bNchtlVmAKc8tKZQs8Qhwau4fV+eIoe4H0=";

  subPackages = [ "cmd/flux" ];

  # The v0.1.0 tag declares Version as a const, so the linker cannot stamp it.
  # Current main makes it a var; backport that one line for this recipe.
  postPatch = ''
    substituteInPlace internal/cli/cli.go \
      --replace-fail 'const Version = "1.0.0"' 'var Version = "1.0.0"'
  '';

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
