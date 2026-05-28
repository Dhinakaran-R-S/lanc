// przma-nif/src/uri_resolver.rs
//
// Parses pzdb:// URIs into backend + table_path + record_id.
//
// Supported URI formats:
//
//   pzdb://local/{did}/{svc}/{space}/{table}[/{record_id}]
//     Uses caller-supplied local_base for connect().
//
//   pzdb://s3/{bucket}/{inst_hash[12]}/{user_hash[16]}/{did}/{svc}/{space}/{table}[/{record_id}]
//     connect_uri = "s3://{bucket}/{inst_hash}/{user_hash}"
//     inst_hash   = BLAKE3(instance_did)[0..12]
//     user_hash   = BLAKE3(user_did)[0..16]
//
//   pzdb://flight/{host}:{port}/{namespace}/{did}/{svc}/{space}/{table}[/{record_id}]
//     Arrow Flight gRPC — stub, Phase 5.
//
//   pzdb://cas/{hash[64]}
//     Content-addressed BLAKE3 blob. No LanceDB connection.
//
//   pzdb://{did}/{svc}/{space}/{table}/{record_id}
//     Legacy local format — backward compatible.

#[derive(Debug, Clone, PartialEq)]
pub enum PzdbBackend {
    /// Local LanceDB. connect() uses local_base supplied by caller.
    Local,
    /// S3-backed LanceDB with namespace segments in the prefix.
    S3 {
        bucket:    String,
        inst_hash: String,  // 12-char BLAKE3 hex
        user_hash: String,  // 16-char BLAKE3 hex
    },
    /// Arrow Flight gRPC (stub).
    Flight {
        host:      String,
        port:      u16,
        namespace: String,
    },
    /// BLAKE3 content-addressed blob. No LanceDB connection required.
    Cas {
        hash: String,  // 64-char lowercase hex
    },
}

#[derive(Debug, Clone)]
pub struct PzdbUri {
    pub backend:    PzdbBackend,
    /// Relative table path within the backend: "{did}/{svc}/{space}/{table}".
    /// Empty for CAS URIs.
    pub table_path: String,
    /// Record identifier, or None for table-only and CAS URIs.
    pub record_id:  Option<String>,
}

impl PzdbUri {
    pub fn parse(uri: &str) -> Result<Self, String> {
        let body = uri
            .strip_prefix("pzdb://")
            .ok_or_else(|| format!("not a pzdb:// URI: {uri}"))?;

        if let Some(rest) = body.strip_prefix("local/") {
            return Self::parse_did_path(rest, PzdbBackend::Local);
        }
        if let Some(rest) = body.strip_prefix("s3/") {
            return Self::parse_s3(rest);
        }
        if let Some(rest) = body.strip_prefix("flight/") {
            return Self::parse_flight(rest);
        }
        if let Some(rest) = body.strip_prefix("cas/") {
            return Self::parse_cas(rest);
        }
        // Legacy: pzdb://{did}/{svc}/{space}/{table}/{record_id}
        if body.starts_with("did:") {
            return Self::parse_did_path(body, PzdbBackend::Local);
        }

        Err(format!("unknown pzdb:// backend in: {uri}"))
    }

    /// LanceDB connect URI for this backend.
    ///
    /// For Local:  returns `local_base` unchanged.
    /// For S3:     returns `"s3://{bucket}/{inst_hash}/{user_hash}"`.
    /// For Flight: returns `"grpc://{host}:{port}/{namespace}"`.
    /// For Cas:    returns an empty string (CAS does not use LanceDB connect).
    pub fn connect_uri(&self, local_base: &str) -> String {
        match &self.backend {
            PzdbBackend::Local =>
                local_base.to_string(),
            PzdbBackend::S3 { bucket, inst_hash, user_hash } =>
                format!("s3://{bucket}/{inst_hash}/{user_hash}"),
            PzdbBackend::Flight { host, port, namespace } =>
                format!("grpc://{host}:{port}/{namespace}"),
            PzdbBackend::Cas { .. } =>
                String::new(),
        }
    }

    pub fn backend_name(&self) -> &'static str {
        match &self.backend {
            PzdbBackend::Local       => "local",
            PzdbBackend::S3  { .. }  => "s3",
            PzdbBackend::Flight { .. }=> "flight",
            PzdbBackend::Cas { .. }  => "cas",
        }
    }

    // ── PRIVATE PARSERS ──────────────────────────────────────────────────────

    /// Parse `{did}/{svc}/{space}/{table}[/{record_id}]` with a pre-determined backend.
    fn parse_did_path(rest: &str, backend: PzdbBackend) -> Result<Self, String> {
        let parts: Vec<&str> = rest.splitn(6, '/').collect();
        if parts.len() < 4 {
            return Err(format!(
                "pzdb URI needs at least did/svc/space/table, got: {rest}"
            ));
        }
        let table_path = parts[..4].join("/");
        let record_id  = parts.get(4).filter(|s| !s.is_empty()).map(|s| s.to_string());

        Ok(PzdbUri { backend, table_path, record_id })
    }

    /// Parse `{bucket}/{inst_hash[12]}/{user_hash[16]}/{did}/{svc}/{space}/{table}[/{record_id}]`.
    fn parse_s3(rest: &str) -> Result<Self, String> {
        // Split into at most 9 parts; 8th is the optional record_id.
        let parts: Vec<&str> = rest.splitn(9, '/').collect();
        if parts.len() < 7 {
            return Err(format!(
                "pzdb://s3/ needs bucket/inst_hash/user_hash/did/svc/space/table, got: {rest}"
            ));
        }
        let bucket    = parts[0].to_string();
        let inst_hash = parts[1].to_string();
        let user_hash = parts[2].to_string();

        if inst_hash.len() != 12 || !inst_hash.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(format!("inst_hash must be exactly 12 hex chars, got: {inst_hash}"));
        }
        if user_hash.len() != 16 || !user_hash.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(format!("user_hash must be exactly 16 hex chars, got: {user_hash}"));
        }

        let table_path = parts[3..7].join("/");
        let record_id  = parts.get(7).filter(|s| !s.is_empty()).map(|s| s.to_string());

        Ok(PzdbUri {
            backend: PzdbBackend::S3 { bucket, inst_hash, user_hash },
            table_path,
            record_id,
        })
    }

    /// Parse `{host}:{port}/{namespace}/{did}/{svc}/{space}/{table}[/{record_id}]`.
    fn parse_flight(rest: &str) -> Result<Self, String> {
        let parts: Vec<&str> = rest.splitn(8, '/').collect();
        if parts.len() < 6 {
            return Err(format!(
                "pzdb://flight/ needs host:port/namespace/did/svc/space/table, got: {rest}"
            ));
        }
        let hp: Vec<&str> = parts[0].splitn(2, ':').collect();
        if hp.len() != 2 {
            return Err(format!("Flight host:port malformed: {}", parts[0]));
        }
        let host = hp[0].to_string();
        let port: u16 = hp[1].parse()
            .map_err(|_| format!("Flight port not a valid u16: {}", hp[1]))?;
        let namespace  = parts[1].to_string();
        let table_path = parts[2..6].join("/");
        let record_id  = parts.get(6).filter(|s| !s.is_empty()).map(|s| s.to_string());

        Ok(PzdbUri {
            backend: PzdbBackend::Flight { host, port, namespace },
            table_path,
            record_id,
        })
    }

    /// Parse a 64-char lowercase BLAKE3 hex hash.
    fn parse_cas(rest: &str) -> Result<Self, String> {
        let hash = rest.trim_end_matches('/').to_string();
        if hash.len() != 64 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(format!(
                "CAS hash must be exactly 64 lowercase hex chars, got {} chars: {hash}",
                hash.len()
            ));
        }
        Ok(PzdbUri {
            backend:    PzdbBackend::Cas { hash },
            table_path: String::new(),
            record_id:  None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_legacy_local() {
        let uri = "pzdb://did:web:alice.com/calendar/core/events/rec123";
        let p = PzdbUri::parse(uri).unwrap();
        assert_eq!(p.backend, PzdbBackend::Local);
        assert_eq!(p.table_path, "did:web:alice.com/calendar/core/events");
        assert_eq!(p.record_id, Some("rec123".to_string()));
    }

    #[test]
    fn parse_explicit_local() {
        let uri = "pzdb://local/did:web:alice.com/calendar/core/events/rec123";
        let p = PzdbUri::parse(uri).unwrap();
        assert_eq!(p.backend, PzdbBackend::Local);
        assert_eq!(p.table_path, "did:web:alice.com/calendar/core/events");
    }

    #[test]
    fn parse_s3() {
        let uri = "pzdb://s3/my-bucket/abc123def456/abcd1234efgh5678/did:web:alice.com/calendar/core/events/rec1";
        let p = PzdbUri::parse(uri).unwrap();
        assert!(matches!(p.backend, PzdbBackend::S3 { .. }));
        assert_eq!(p.table_path, "did:web:alice.com/calendar/core/events");
        assert_eq!(p.connect_uri("/unused"), "s3://my-bucket/abc123def456/abcd1234efgh5678");
    }

    #[test]
    fn parse_flight() {
        let uri = "pzdb://flight/db.przma.net:50051/prod/did:web:alice.com/calendar/core/events/rec1";
        let p = PzdbUri::parse(uri).unwrap();
        if let PzdbBackend::Flight { host, port, namespace } = &p.backend {
            assert_eq!(host, "db.przma.net");
            assert_eq!(*port, 50051);
            assert_eq!(namespace, "prod");
        } else {
            panic!("expected Flight backend");
        }
    }

    #[test]
    fn parse_cas() {
        let hash = "a".repeat(64);
        let uri = format!("pzdb://cas/{hash}");
        let p = PzdbUri::parse(&uri).unwrap();
        assert!(matches!(p.backend, PzdbBackend::Cas { .. }));
        assert_eq!(p.table_path, "");
        assert_eq!(p.record_id, None);
    }

    #[test]
    fn invalid_s3_inst_hash_length() {
        let uri = "pzdb://s3/bucket/tooshort/abcd1234efgh5678/did:web:a.com/c/c/t/r";
        assert!(PzdbUri::parse(uri).is_err());
    }
}
