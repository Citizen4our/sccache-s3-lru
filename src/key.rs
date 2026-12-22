//! Object key parsing and filer path encoding.

use std::fmt::Write as _;
use std::str::FromStr;

use derive_more::{Display, Error};
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};

/// Error returned when an object key cannot be parsed.
#[derive(Debug, Display, Eq, Error, PartialEq)]
#[display("invalid object key")]
pub struct ParseError;

/// One S3 object: a bucket and a decoded key.
///
/// The key never holds `.`/`..`/empty segments.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ObjectKey {
    bucket: String,
    key: String,
}

impl ObjectKey {
    const FILER_SET: &AsciiSet = &CONTROLS
        .add(b' ')
        .add(b'"')
        .add(b'#')
        .add(b'%')
        .add(b'<')
        .add(b'>')
        .add(b'?')
        .add(b'`')
        .add(b'{')
        .add(b'}');

    fn valid_key(key: &str) -> bool {
        !key.is_empty()
            && !key.contains('\0')
            && key
                .split('/')
                .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
    }

    /// Percent-encodes each path segment and keeps `/`.
    pub fn encode_segments(path: &str) -> String {
        let mut encoded = String::with_capacity(path.len());
        for (index, segment) in path.split('/').enumerate() {
            if index > 0 {
                encoded.push('/');
            }
            write!(encoded, "{}", utf8_percent_encode(segment, Self::FILER_SET))
                .expect("write to string");
        }
        encoded
    }

    /// Builds an object key from a bucket and a decoded key.
    pub fn new(bucket: &str, key: &str) -> Option<Self> {
        if bucket.is_empty() || bucket.contains('/') || !Self::valid_key(key) {
            return None;
        }
        Some(Self {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
        })
    }

    /// Returns the storage id `bucket/key`.
    pub fn id(&self) -> String {
        format!("{}/{}", self.bucket, self.key)
    }

    /// Returns the bucket name.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Returns the decoded object key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the SeaweedFS filer path `/buckets/<bucket>/<encoded key>`.
    pub fn filer_path(&self) -> String {
        format!(
            "/buckets/{}/{}",
            self.bucket,
            Self::encode_segments(&self.key)
        )
    }
}

impl FromStr for ObjectKey {
    type Err = ParseError;

    fn from_str(id: &str) -> Result<Self, Self::Err> {
        let (bucket, key) = id.split_once('/').ok_or(ParseError)?;
        Self::new(bucket, key).ok_or(ParseError)
    }
}

impl TryFrom<(&str, &str)> for ObjectKey {
    type Error = ParseError;

    fn try_from((path, tracked_bucket): (&str, &str)) -> Result<Self, Self::Error> {
        let rest = path.strip_prefix('/').ok_or(ParseError)?;
        let (bucket, raw_key) = rest.split_once('/').ok_or(ParseError)?;
        if bucket != tracked_bucket {
            return Err(ParseError);
        }
        let key = percent_decode_str(raw_key)
            .decode_utf8()
            .map_err(|_| ParseError)?;
        Self::new(bucket, &key).ok_or(ParseError)
    }
}

#[cfg(test)]
mod test {
    use super::ObjectKey;

    #[test]
    fn parses_an_sccache_path() {
        let key = ObjectKey::try_from(("/sccache/sccache/0/0/1/abc", "sccache")).unwrap();
        assert_eq!(key.id(), "sccache/sccache/0/0/1/abc");
        assert_eq!(key.bucket(), "sccache");
        assert_eq!(key.key(), "sccache/0/0/1/abc");
        assert_eq!(key.filer_path(), "/buckets/sccache/sccache/0/0/1/abc");
    }

    #[test]
    fn other_buckets_are_not_tracked() {
        assert_eq!(ObjectKey::try_from(("/other/x/y", "sccache")).ok(), None);
    }

    #[test]
    fn bucket_level_paths_are_not_objects() {
        assert_eq!(ObjectKey::try_from(("/sccache", "sccache")).ok(), None);
        assert_eq!(ObjectKey::try_from(("/sccache/", "sccache")).ok(), None);
        assert_eq!(ObjectKey::try_from(("/", "sccache")).ok(), None);
    }

    #[test]
    fn traversal_and_empty_segments_are_rejected() {
        for path in [
            "/sccache/a/../b",
            "/sccache/./b",
            "/sccache/%2e%2e/b",
            "/sccache//b",
            "/sccache/a/",
            "/sccache/a%00b",
        ] {
            assert_eq!(ObjectKey::try_from((path, "sccache")).ok(), None, "{path}");
        }
    }

    #[test]
    fn percent_escapes_round_trip_to_the_filer_path() {
        let key = ObjectKey::try_from(("/sccache/a%20b/c%3Fd", "sccache")).unwrap();
        assert_eq!(key.key(), "a b/c?d");
        assert_eq!(key.filer_path(), "/buckets/sccache/a%20b/c%3Fd");
    }

    #[test]
    fn id_round_trips() {
        let key = ObjectKey::new("sccache", "p/q").unwrap();
        assert_eq!(key.id().parse::<ObjectKey>().ok(), Some(key));
        assert_eq!("nobucketslash".parse::<ObjectKey>().ok(), None);
    }

    #[test]
    fn encode_segments_escapes_each_segment_and_keeps_slashes() {
        assert_eq!(ObjectKey::encode_segments("a b/c?d/e"), "a%20b/c%3Fd/e");
        assert_eq!(ObjectKey::encode_segments(""), "");
    }
}
