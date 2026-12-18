# Installation and execution guide for end-to-end tests of the fink-broker

This document provides instructions on how to install and run end-to-end (e2e) tests for the `fink-broker`

## Prerequisites

Before proceeding, ensure you have the following prerequisites:

- Access to a Linux workstation with 16GB+ memory and 100GB+ disk
- Go programming language installed (version 1.21.4).
- Docker installed.
- `sudo` access required

## Steps to Install and Run E2E Tests

Follow these steps to install and run the end-to-end tests:

### Checkout Code

Ensure you have the code checked out onto your local environment.

```bash
git clone github.com/astrolabsoftware/fink-broker
cd fink-broker
```

### Install ciux

Install the `ciux` version pinned in `e2e/run.sh` (`ciux_version`) and in
`.github/workflows/e2e-common.yml` (`CIUX_VERSION`): an older `ciux` fails with
`Error: unknown flag: --build`.

```bash
go install github.com/k8s-school/ciux@v0.0.7-rc6
```

`ciux` is installed in `$(go env GOPATH)/bin`, which must be in your `PATH`.
See also the [ciux install guide](https://github.com/k8s-school/ciux#installation).

### Ciux Project Ignition

Ignite the project using `ciux`.

```bash
# Create directory for ciux configuration
mkdir -p ~/.ciux
# Define variables below for all the following commands
export SUFFIX="noscience"
export CIUXCONFIG=$HOME/.ciux/ciux.sh
# Ignite the project
ciux ignite --selector itest $PWD --build "$SUFFIX"
```

### Install pre-requisites, Fink-Alert-Simulator and Fink-Broker

```bash
# Create a Kubernetes cluster (Kind)
# Install OLM and ArgoCD operators.
./e2e/prereq-install.sh

# Run ArgoCD
./e2e/argocd.sh

# Run the night of the CI: no Spark job is deployed in CI, the night is run
# through the Argo WorkflowTemplate, as any catch-up, on the night of the
# topic written by the simulator
./e2e/catchup.sh -n "$(finkctl get sim-night --timeout 5m)"
```

### Check Results

Check the results of the tests.

```bash
./e2e/check-results.sh
```

## Conclusion

By following these steps, you should be able to install and run the end-to-end tests successfully.
