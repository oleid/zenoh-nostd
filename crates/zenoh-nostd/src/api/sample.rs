use core::str::FromStr;

use zenoh_proto::{CollectionError, fields::Encoding, keyexpr};

#[derive(Debug)]
/// A borrowed sample view; copy it before returning from a receive callback.
///
/// The view also carries the payload encoding metadata of the originating
/// message. Use [`FixedCapacitySample`] for bounded owned storage, or
/// `AllocSample` with `alloc`. The owned forms implement `TryFrom<&Sample>`
/// for channel delivery.
pub struct Sample<'a> {
    ke: &'a keyexpr,
    payload: &'a [u8],
    encoding: Encoding<'a>,
}

impl<'a> Sample<'a> {
    /// Construct a borrowed view of a validated key and payload with the
    /// default (raw bytes) encoding; neither key nor payload is copied.
    pub fn new(ke: &'a keyexpr, payload: &'a [u8]) -> Self {
        Self {
            ke,
            payload,
            encoding: Encoding::default(),
        }
    }

    /// Construct a borrowed view that also carries the payload encoding
    /// metadata; nothing is copied.
    pub fn new_with_encoding(ke: &'a keyexpr, payload: &'a [u8], encoding: Encoding<'a>) -> Self {
        Self {
            ke,
            payload,
            encoding,
        }
    }

    /// Borrow the validated key expression without copying its text.
    pub fn keyexpr(&self) -> &keyexpr {
        self.ke
    }

    /// Borrow the payload bytes without decoding or copying them.
    pub fn payload(&self) -> &[u8] {
        self.payload
    }

    /// Borrow the payload encoding metadata without copying it.
    pub fn encoding(&self) -> &Encoding<'a> {
        &self.encoding
    }
}

#[derive(Debug)]
/// Owned sample with key/payload capacities measured in bytes.
///
/// Conversion from a borrowed [`Sample`] copies the key, payload, and encoding
/// identifier and returns `CollectionTooSmall` if the key or payload does not
/// fit. The encoding schema is not retained: a sample copied into this form
/// cannot be re-published with its original schema. [`Self::encoding`] reports
/// the identifier with no schema.
///
/// ```
/// use zenoh_nostd::session::{FixedCapacitySample, Sample};
/// use zenoh_nostd::session::zenoh::keyexpr;
/// let key = keyexpr::new("demo/temp")?;
/// let sample = Sample::new(key, b"21");
/// let owned = FixedCapacitySample::<32, 8>::try_from(&sample)?;
/// assert_eq!(owned.as_ref().payload(), b"21");
/// assert!(FixedCapacitySample::<4, 8>::try_from(&sample).is_err());
/// assert!(FixedCapacitySample::<32, 1>::try_from(&sample).is_err());
/// # Ok::<(), zenoh_nostd::session::Error>(())
/// ```
pub struct FixedCapacitySample<const MAX_KEYEXPR: usize, const MAX_PAYLOAD: usize> {
    ke: heapless::String<MAX_KEYEXPR>,
    payload: heapless::Vec<u8, MAX_PAYLOAD>,
    encoding_id: u16,
}

impl<const MAX_KEYEXPR: usize, const MAX_PAYLOAD: usize>
    FixedCapacitySample<MAX_KEYEXPR, MAX_PAYLOAD>
{
    /// Borrow the validated key expression without copying its text.
    pub fn keyexpr(&self) -> &keyexpr {
        keyexpr::from_str_unchecked(self.ke.as_str())
    }

    /// Borrow the payload bytes without decoding or copying them.
    pub fn payload(&self) -> &[u8] {
        self.payload.as_slice()
    }

    /// The payload encoding metadata; the schema is not retained, so the
    /// reported encoding carries no schema.
    pub fn encoding(&self) -> Encoding<'static> {
        Encoding {
            id: self.encoding_id,
            schema: None,
        }
    }

    /// Borrow a sample view tied to this owned value; no allocation or copy
    /// occurs. The reported encoding carries no schema.
    pub fn as_ref(&self) -> Sample<'_> {
        Sample {
            ke: self.keyexpr(),
            payload: self.payload(),
            encoding: self.encoding(),
        }
    }
}

impl<const MAX_KEYEXPR: usize, const MAX_PAYLOAD: usize> TryFrom<&Sample<'_>>
    for FixedCapacitySample<MAX_KEYEXPR, MAX_PAYLOAD>
{
    type Error = CollectionError;

    fn try_from(value: &Sample<'_>) -> Result<Self, Self::Error> {
        Ok(Self {
            ke: heapless::String::from_str(value.keyexpr().as_str())
                .map_err(|_| CollectionError::CollectionTooSmall)?,
            payload: heapless::Vec::from_slice(value.payload())
                .map_err(|_| CollectionError::CollectionTooSmall)?,
            encoding_id: value.encoding().id,
        })
    }
}

#[cfg(feature = "alloc")]
#[derive(Debug)]
/// Heap-owned sample copied from a borrowed [`Sample`], available with `alloc`.
///
/// The copy preserves the payload encoding identifier and schema bytes.
pub struct AllocSample {
    ke: alloc::string::String,
    payload: alloc::vec::Vec<u8>,
    encoding_id: u16,
    encoding_schema: Option<alloc::vec::Vec<u8>>,
}

#[cfg(feature = "alloc")]
impl AllocSample {
    /// Borrow the validated key expression without copying its text.
    pub fn keyexpr(&self) -> &keyexpr {
        keyexpr::from_str_unchecked(self.ke.as_str())
    }

    /// Borrow the payload bytes without decoding or copying them.
    pub fn payload(&self) -> &[u8] {
        self.payload.as_slice()
    }

    /// Borrow the payload encoding metadata; its schema bytes are owned by
    /// this value and borrow through the returned reference.
    pub fn encoding(&self) -> Encoding<'_> {
        Encoding {
            id: self.encoding_id,
            schema: self.encoding_schema.as_deref(),
        }
    }

    /// Borrow a sample view tied to this owned value; no allocation or copy
    /// occurs.
    pub fn as_ref(&self) -> Sample<'_> {
        Sample {
            ke: self.keyexpr(),
            payload: self.payload(),
            encoding: self.encoding(),
        }
    }
}

#[cfg(feature = "alloc")]
impl TryFrom<&Sample<'_>> for AllocSample {
    type Error = CollectionError;

    fn try_from(value: &Sample<'_>) -> Result<Self, Self::Error> {
        let encoding = value.encoding();
        Ok(Self {
            ke: alloc::string::String::from(value.keyexpr().as_str()),
            payload: alloc::vec::Vec::from(value.payload()),
            encoding_id: encoding.id,
            encoding_schema: encoding.schema.map(alloc::vec::Vec::from),
        })
    }
}
#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;

    #[test]
    fn borrowed_sample_defaults_to_raw_bytes_encoding() {
        let key = keyexpr::new("demo/temp").unwrap();
        let sample = Sample::new(key, b"21");
        assert_eq!(sample.encoding().id, 0);
        assert_eq!(sample.encoding().schema, None);
    }

    #[test]
    fn borrowed_sample_preserves_encoding_metadata() {
        let key = keyexpr::new("demo/temp").unwrap();
        let encoding = Encoding {
            id: 0x1234,
            schema: Some(b"{\"type\":\"long\"}".as_slice()),
        };
        let sample = Sample::new_with_encoding(key, b"\x01", encoding);
        assert_eq!(sample.encoding().id, 0x1234);
        assert_eq!(
            sample.encoding().schema,
            Some(b"{\"type\":\"long\"}".as_slice())
        );
    }

    #[test]
    fn fixed_capacity_sample_keeps_encoding_id_and_drops_schema() {
        let key = keyexpr::new("demo/temp").unwrap();
        let encoding = Encoding {
            id: 7,
            schema: Some(b"schema".as_slice()),
        };
        let sample = Sample::new_with_encoding(key, b"21", encoding);
        let owned = FixedCapacitySample::<32, 8>::try_from(&sample).unwrap();
        assert_eq!(owned.encoding().id, 7);
        let view = owned.as_ref();
        assert_eq!(view.encoding().id, 7);
        assert_eq!(view.encoding().schema, None);
    }

    #[cfg(feature = "alloc")]
    #[test]
    fn alloc_sample_keeps_encoding_id_and_schema() {
        let key = keyexpr::new("demo/temp").unwrap();
        let encoding = Encoding {
            id: 7,
            schema: Some(b"schema".as_slice()),
        };
        let sample = Sample::new_with_encoding(key, b"21", encoding);
        let owned = AllocSample::try_from(&sample).unwrap();
        assert_eq!(owned.encoding().id, 7);
        assert_eq!(owned.encoding().schema, Some(b"schema".as_slice()));
        let view = owned.as_ref();
        assert_eq!(view.encoding().id, 7);
        assert_eq!(view.encoding().schema, Some(b"schema".as_slice()));
    }

    #[cfg(feature = "alloc")]
    #[test]
    fn alloc_sample_round_trips_an_empty_schema() {
        let key = keyexpr::new("demo/temp").unwrap();
        let encoding = Encoding {
            id: 9,
            schema: Some(b"".as_slice()),
        };
        let sample = Sample::new_with_encoding(key, b"21", encoding);
        let owned = AllocSample::try_from(&sample).unwrap();
        assert_eq!(owned.encoding().schema, Some(b"".as_slice()));
    }
}
