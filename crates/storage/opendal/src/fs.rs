// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use iceberg::Result;
use opendal::Operator;
use opendal::services::FsConfig;

use crate::utils::from_opendal_error;

/// Build new opendal operator rooted at `root`.
pub(crate) fn fs_config_build(root: &str) -> Result<Operator> {
    let mut cfg = FsConfig::default();
    cfg.root = Some(root.to_string());

    Operator::from_config(cfg).map_err(from_opendal_error)
}

/// Splits a local path into the operator root and the path relative to it.
///
/// On Windows the root is the path's prefix and root directory, such as `C:\`.
pub(crate) fn fs_split_root(path: &str) -> (&str, &str) {
    #[cfg(windows)]
    {
        use std::path::{Component, Path};

        let trimmed = path.trim_start_matches('/');
        let mut components = Path::new(trimmed).components();
        if let Some(Component::Prefix(prefix)) = components.next() {
            let mut len = prefix.as_os_str().len();
            if matches!(components.next(), Some(Component::RootDir)) {
                len += 1;
            }
            if let (Some(root), Some(relative)) = (trimmed.get(..len), trimmed.get(len..)) {
                return (root, relative);
            }
        }
    }
    ("/", path)
}

#[cfg(test)]
mod tests {
    use super::fs_split_root;

    #[cfg(not(windows))]
    #[test]
    fn split_root_keeps_unix_paths() {
        assert_eq!(fs_split_root("/tmp/warehouse/t"), ("/", "/tmp/warehouse/t"));
        assert_eq!(fs_split_root("tmp/warehouse"), ("/", "tmp/warehouse"));
    }

    #[cfg(windows)]
    #[test]
    fn split_root_uses_windows_drive() {
        assert_eq!(
            fs_split_root(r"C:\Users\a\warehouse0/default/t"),
            (r"C:\", r"Users\a\warehouse0/default/t")
        );
        assert_eq!(fs_split_root("/C:/Users/a/t"), ("C:/", "Users/a/t"));
        assert_eq!(fs_split_root("C:relative"), ("C:", "relative"));
        assert_eq!(fs_split_root("/no/drive"), ("/", "/no/drive"));
    }
}
