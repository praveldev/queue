# Changelog

`pravel-queue` follows [Semantic Versioning](https://semver.org). Before 1.0, a new minor version may break code, and its entry says what to write instead.

## 0.3.0

For [pravel](https://github.com/praveldev/pravel) 0.3.0.

- **A method named like a lifecycle hook now runs by itself.** In a block of `#[injectable]` or `#[controller]`, `on_module_init`, `on_application_bootstrap`, `on_module_destroy`, `before_application_shutdown` and `on_application_shutdown` are hooks of the class: search your blocks for these names, and rename a method that is no hook.
- The samples declare the data of a job with `#[interface]`, and need no `serde`.

## 0.2.0

- For [pravel](https://github.com/praveldev/pravel) 0.2.0. Nothing else has changed for users.

## 0.1.0

- The first version, for [pravel](https://github.com/praveldev/pravel) 0.1.0.
