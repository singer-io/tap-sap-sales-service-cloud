# Changelog

## 1.2.0
 - Remove the discovery-time stream probe. All entity sets are now emitted in the catalog. [#15](https://github.com/singer-io/tap-sap-sales-service-cloud/pull/15)

## 1.1.0
 - Add support for checkpointing of Full table streams.[#13](https://github.com/singer-io/tap-sap-sales-service-cloud/pull/13)

## 1.0.3
 - Add batch limit recovery and null-filter fallback for the batched requests. [#12](https://github.com/singer-io/tap-sap-sales-service-cloud/pull/12)

## 1.0.2
- Batch parent child sync.[#9](https://github.com/singer-io/tap-sap-sales-service-cloud/pull/9)

## 1.0.1
- Remove `replication-method` from the root-metadata.[#8](https://github.com/singer-io/tap-sap-sales-service-cloud/pull/8)

## 1.0.0
- Updated child streams from Full Table to Incremental replication when the parent uses Incremental replication.[#7](https://github.com/singer-io/tap-sap-sales-service-cloud/pull/7)

## 0.0.3
- Hardened SSRF protections for OData paths and credentialed request redirects.[#6](https://github.com/singer-io/tap-sap-sales-service-cloud/pull/6)

## 0.0.2
- Add support for `null` values in replication key fields. [#4](https://github.com/singer-io/tap-sap-sales-service-cloud/pull/4)

## 0.0.1
- Initial production-oriented implementation of `tap-sap-sales-service-cloud`.
