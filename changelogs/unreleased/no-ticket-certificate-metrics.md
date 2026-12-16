## feature/monitoring

* With declarative configuration, Tarantool now checks every certificate
  in each local PEM bundle and warns about the earliest expiration.
  Checks run at startup, on reload, and every 12 hours.
