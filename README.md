<div align="center">
  <a href="https://quanux.org/HiveDB"><img src="assets/hivedb-hero-terminal.svg" width="100%" alt="QuanuX HiveDB · Data lake · Reproduce a query across capture rotations."></a>
  <img src="assets/hivedb-pillars-matrix.svg" width="100%" alt="Segment A · Arrivals 1–1,000 · Preserve the source identity → Segment B · Arrival 1,001 · Local sequence restarts at 1 → Replay · One dataset pin · Apply both time cutoffs">
  <img src="assets/hivedb-formal-specs.svg" width="100%" alt="HiveDBLake · HiveDB::lake · CMake 3.31+   /   POSIX">
</div>

<div align="center">

# QuanuX HiveDB · Data lake

**Which file contains the next observation?**

[Worked example](#worked-example) · [Install](#rolling-install) · [Build from source](#build-from-source) · [HiveDB core](https://github.com/QuanuX/HiveDB) · [Downloads](https://quanux.org/HiveDB#install)

</div>

Joining rotations requires more than sorting by time. The lake assigns global arrival positions to verified Parquet partitions and gives each published dataset a version and digest. Researchers can return to the exact data selected for an earlier study.

## Worked example

Suppose the first rotation covers global arrivals 1–1,000. The next rotation starts locally at 1 and globally at 1,001. With the second version and its trusted digest, inspect both sides of the boundary and issue a strict lookup.

```sh
hive-lake verify "$lake" "$version" "$pin"
hive-lake scan ticks "$lake" "$version" "$pin" 999 1002
hive-lake as-of "$lake" "$version" "$pin" 5000000 1001 --strict
```

[Catalog and verification session](plugins/include/hivedb/lake.hpp) · [Command grammar](tools/lake.cpp)

The strict lookup rejects a cutoff beyond the pinned data. A warm `Session` rechecks the manifest chain and may reuse prior payload hashes on a trusted filesystem with reliable change times. Inspect `stats()` for actual reuse. Call free `verify` for a fresh scrub, including silent media damage.

Use a stable, trusted directory for the lake. Supply a path without parent traversal or symlink components. Relative paths start from the current directory. The reader opens each component relative to its parent before accessing the pinned history.

## Rolling install

This selection builds **HiveDBLake 0.2.0** in the HiveDB rolling distribution. The RC4 bundle pairs the 0.2.0 extensions with the 0.1.0 native SDK. On Linux or macOS, provide CMake 3.31+, a C++26 toolchain and the [prerequisites below](#build-from-source).

```sh
conda create -n hivedb --override-channels -c QuanuX/label/rolling hivedb
conda activate hivedb
hive-plugins install --plugin lake
export PATH="$CONDA_PREFIX/opt/hivedb/0.2.0rc4/bin:$PATH"
```

The installer includes HiveDB dependencies. Supply external development libraries separately. Use the paths printed by the installer if your prefix or release changes. To select this frozen beta in a fresh environment, use `-c QuanuX/label/beta hivedb=0.2.0rc4` in place of the rolling channel and package above.

## Build from source

This component requires HiveDBParquet 0.2.0 EXACT CONFIG, POSIX. Use `prerequisites` for the installed prefixes separated by semicolons and `prefix` for a new installation directory.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_PREFIX_PATH="$prerequisites"
cmake --build build --parallel
cmake --install build
```

Import the installed target in a project with an existing `review` executable.

```cmake
find_package(HiveDBLake 0.2.0 EXACT CONFIG REQUIRED)
target_link_libraries(review PRIVATE HiveDB::lake)
```

Keep this prefix separate from earlier combined HiveDBPlugins installations. Use a consistent core mode and compatible toolchain across linked packages.

## Ownership and license

**Copyright © 2026 QuanuX.** QuanuX develops and maintains HiveDB and does not accept outside contributions.

QuanuX licenses this component under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`). See [NOTICE](NOTICE) for attribution.
