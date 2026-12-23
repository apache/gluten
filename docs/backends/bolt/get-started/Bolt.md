---
layout: page
title: Gluten with Bolt Backend
nav_order: 10
parent: Getting-Started
---

# How to Build Bolt
## Independent Compilation of Bolt
Please refer to [Bolt Getting Started](https://github.com/bytedance/bolt/blob/main/README.md#getting-started)

## Compilation of Bolt as Gluten's Backend

All commands below are run from the root directory of the Gluten source code.

### Prerequisites
* Linux operating system
* GCC 10/11/12 or Clang 16
* Python 3 (virtualenv or Conda) for Conan

Linux with kernel version > 5.4 is preferred, since Bolt enables io_uring when the kernel supports it.

If the system GCC version is too old, it is recommended to install GCC from source code:
```shell
# run with root privilege
bash ./dev/install-gcc.sh 12.5.0
```

Bolt adopts Conan as its package manager. Conan is an open-source, cross-platform package management tool.
We provide dedicated scripts to assist developers in setting up and installing Bolt's dependencies.
```shell
bash ./dev/install-conan.sh
```

We also provide a Dockerfile to build a Docker image for the **Bolt** backend. It includes all the prerequisites required to build Gluten with Bolt backend.
```shell
docker buildx build -t bolt -f dev/docker/Dockerfile.centos8-bolt .
```

### Build Bolt Backend
To install bolt recipe for Gluten:
```shell
# Install the recipes of Bolt and its third-party dependencies
make bolt-recipe

# specify a version of Bolt (release or branch)
# `main` branch is the default
make bolt-recipe  BOLT_BUILD_VERSION=main
```

To build bolt backend:
```shell
make release

# or specify the version for Bolt, and the version for Gluten
make release BOLT_BUILD_VERSION=main GLUTEN_BUILD_VERSION=main
```
Note that the missing third-party binaries will be built from source for the first time.

### Build Gluten

```shell
# install arrow dependency for gluten
make arrow

make jar_spark35
```
