## feature/monitoring

* With declarative configuration, Tarantool now checks every certificate
  in each local PEM bundle and warns about the earliest expiration.
  Checks run at startup, on reload, and every 12 hours.
  The checker also monitors certificates used by listeners, replication,
  sharding, and `connpool`.
  For `connpool`, checks start on the first connection attempt and stop
  on cache eviction, even if a reconnect fails. If the first connection
  attempt fails before the pool can cache a connection, it tracks the
  paths until the next attempt or the idle timeout.
  Applications can use `require('certificates').register(name, callback)`
  to provide a list of paths. Registering the same name replaces the
  callback. Both registration and `unregister(name)` schedule a background
  check.
  The new `ssl` metrics group reports when each certificate expires and
  whether the latest check succeeded for each file and for the instance.
