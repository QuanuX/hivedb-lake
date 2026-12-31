// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include <hivedb/lake.hpp>
#include <cstdlib>
#include <filesystem>
#include <string>

namespace fs = std::filesystem;

int main() {
  std::string work = "lake-consumer-XXXXXX";
  if (!::mkdtemp(work.data()))
    return 1;
  struct Workspace {
    fs::path root;
    ~Workspace() {
      std::error_code ignored;
      fs::remove_all(root, ignored);
    }
  } lab{work};
  const auto nested = lab.root / "real" / "nested";
  fs::create_directories(nested);
  fs::create_directory_symlink("real", lab.root / "alias");
  hivedb::lake::Session relative(nested), absolute(fs::absolute(nested));
  for (const auto &path : {lab.root / "alias", lab.root / "alias" / "nested",
                           nested / ".." / "nested", fs::path(work + std::string(1, '\0'))}) {
    try {
      hivedb::lake::Session invalid(path);
      return 1;
    } catch (const hivedb::Error &e) {
      if (e.code() != hivedb::Errc::io && e.code() != hivedb::Errc::invalid_input)
        return 1;
    }
  }
  return fs::is_empty(nested) ? 0 : 1;
}
