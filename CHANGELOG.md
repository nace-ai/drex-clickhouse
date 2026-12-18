# Changelog

## 0.1.3

- `drex_decide_image` accepts Drex's current image models again. Drex now serves `drex-max-v2` (which `drex-latest`
  points to) and `drex-max-v1.2`, and answers the retired `drex-max` and `drex-max-v1.1` with `drex-max-v1.2`, so
  0.1.2 refused every image call, the default `drex-max` included. Both versions are now treated as image models.
- Defaults are unchanged: image calls still default to `drex-max`. Pass `'drex-latest'` to use `drex-max-v2`.
- Requests send `X-Nace-Client: drex-clickhouse/0.1.3`.

## 0.1.2

The first public release.
