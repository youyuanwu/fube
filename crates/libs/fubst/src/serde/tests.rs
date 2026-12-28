use super::*;
use crate::{MAX_COLLECTION_COUNT, MAX_DEPTH, MAX_OBJECT_SIZE, MAX_STRING_UNITS};
use ::serde::ser::SerializeStruct;
use std::{cell::Cell, fmt::Write};

mod enums;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Row {
    text: String,
    number: i64,
    guid: Guid,
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Sample {
    small: u16,
    signed: i32,
    unsigned: u32,
    large: u64,
    yes: bool,
    row: Row,
    bytes: ByteArray,
    rows: ObjectArray<Vec<Row>>,
}
fn row() -> Row {
    Row {
        text: "A🦀é".into(),
        number: i64::MIN,
        guid: Guid(std::array::from_fn(|i| (i + 1) as u8)),
    }
}
fn write_row(e: &mut Encoder, value: &Row) -> Result<()> {
    e.string(&value.text)?;
    e.i64(value.number).unwrap();
    e.guid(&value.guid.0).unwrap();
    Ok(())
}
#[test]
fn derived_bytes_match_independent_native_schema() {
    for empty in [false, true] {
        let value = Sample {
            small: u16::MAX,
            signed: i32::MIN,
            unsigned: u32::MAX,
            large: u64::MAX,
            yes: !empty,
            row: row(),
            bytes: ByteArray(if empty {
                vec![]
            } else {
                vec![0, 0x1f, 0x2f, 0x3f, 255]
            }),
            rows: ObjectArray(if empty { vec![] } else { vec![row()] }),
        };
        let mut old = Encoder::new();
        old.object(|e| {
            e.u16(value.small).unwrap();
            e.i32(value.signed).unwrap();
            e.u32(value.unsigned).unwrap();
            e.u64(value.large).unwrap();
            e.boolean(value.yes).unwrap();
            e.object(|e| write_row(e, &value.row))?;
            e.byte_array(&value.bytes.0)?;
            e.object_array(&value.rows.0, write_row)
        })
        .unwrap();
        let bytes = to_vec(&value).unwrap();
        assert_eq!(bytes, old.finish());
        assert_eq!(from_slice::<Sample>(&bytes).unwrap(), value);
        for end in 0..bytes.len() {
            assert!(matches!(
                from_slice::<Sample>(&bytes[..end]),
                Err(Error::Protocol(_))
            ));
        }
        let mut extra = bytes;
        extra.push(0);
        assert!(from_slice::<Sample>(&extra).is_err());
    }
}

macro_rules! bitflags_case {
    ($test:ident, $bits:ty, $method:ident) => {
        #[test]
        fn $test() {
            bitflags::bitflags! {
                #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
                #[serde(transparent)]
                struct Flags: $bits {
                    const A = 1;
                    const B = 2;
                }
            }
            #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
            struct Payload {
                flags: Flags,
                tail: bool,
            }
            for bits in [0, 1, 3, 8, <$bits>::MIN, <$bits>::MAX] {
                let flags = Flags::from_bits_retain(bits);
                let bytes = to_vec(&flags).unwrap();
                let mut native = Encoder::new();
                native.$method(bits).unwrap();
                assert_eq!(bytes, native.finish());
                assert_eq!(from_slice::<Flags>(&bytes).unwrap().bits(), bits);

                let payload = Payload { flags, tail: true };
                let bytes = to_vec(&payload).unwrap();
                let mut native = Encoder::new();
                native
                    .object(|e| {
                        e.$method(bits)?;
                        e.boolean(true).unwrap();
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(bytes, native.finish());
                assert_eq!(from_slice::<Payload>(&bytes).unwrap(), payload);
            }
        }
    };
}

bitflags_case!(bitflags_u16_preserves_native_bits, u16, u16);
bitflags_case!(bitflags_u32_preserves_native_bits, u32, u32);
bitflags_case!(bitflags_u64_preserves_native_bits, u64, u64);
bitflags_case!(bitflags_i32_preserves_native_bits, i32, i32);
bitflags_case!(bitflags_i64_preserves_native_bits, i64, i64);

#[test]
fn bitflags_unsupported_width_fails_explicitly() {
    bitflags::bitflags! {
        #[derive(Serialize, Deserialize)]
        struct Flags: u8 {
            const A = 1;
        }
    }
    assert!(matches!(to_vec(&Flags::A), Err(Error::InvalidInput(_))));
    assert!(matches!(from_slice::<Flags>(&[1]), Err(Error::Protocol(_))));
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Pair(u32, String);
#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Newtype(Pair);
#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Empty {}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct NoBody(());

#[test]
fn root_unit_is_empty_with_zero_limits_and_transparent_newtypes() {
    let limits = Limits {
        max_bytes: 0,
        max_depth: 0,
    };
    assert!(to_vec(&()).unwrap().is_empty());
    from_slice::<()>(&[]).unwrap();
    assert!(to_vec_with_limits(&(), limits).unwrap().is_empty());
    from_slice_with_limits_and_budget::<()>(&[], limits, &mut |_| {
        panic!("an empty root must not reserve allocations")
    })
    .unwrap();
    assert!(to_vec_with_limits(&NoBody(()), limits).unwrap().is_empty());
    assert_eq!(
        from_slice_with_limits::<NoBody>(&[], limits).unwrap(),
        NoBody(())
    );
}

#[test]
fn root_unit_rejects_nonempty_input_without_changing_empty_object_framing() {
    let mut native = Encoder::new();
    native.object(|_| Ok(())).unwrap();
    let framed = to_vec(&Empty {}).unwrap();
    assert_eq!(framed, native.finish());
    assert!(!framed.is_empty());
    assert_eq!(from_slice::<Empty>(&framed).unwrap(), Empty {});
    assert!(from_slice::<Empty>(&[]).is_err());
    for bytes in [framed, to_vec(&false).unwrap(), vec![0xff]] {
        assert!(matches!(from_slice::<()>(&bytes), Err(Error::Protocol(_))));
        assert!(matches!(
            from_slice::<NoBody>(&bytes),
            Err(Error::Protocol(_))
        ));
    }
}

#[test]
fn unit_cannot_erase_native_fields_or_container_elements() {
    #[derive(Debug, Serialize, Deserialize)]
    struct Fields {
        head: u32,
        unit: NoBody,
        tail: u32,
    }
    assert!(matches!(
        to_vec(&Fields {
            head: 1,
            unit: NoBody(()),
            tail: 2,
        }),
        Err(Error::InvalidInput(_))
    ));
    let mut native = Encoder::new();
    native
        .object(|encoder| {
            encoder.u32(1)?;
            assert!(matches!(
                to_fields(encoder, &()),
                Err(Error::InvalidInput(_))
            ));
            encoder.u32(2)
        })
        .unwrap();
    let bytes = native.finish();
    assert!(matches!(
        from_slice::<Fields>(&bytes),
        Err(Error::Protocol(_))
    ));
    let mut decoder = Decoder::new(&bytes);
    decoder
        .object(|decoder| {
            assert_eq!(decoder.u32()?, 1);
            assert!(matches!(
                from_fields::<()>(decoder),
                Err(Error::Protocol(_))
            ));
            assert_eq!(decoder.u32()?, 2);
            Ok(())
        })
        .unwrap();
    decoder.finish().unwrap();
    assert!(matches!(
        to_vec(&Pointer(Some(()))),
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        from_slice::<Pointer<()>>(&to_vec(&Pointer(Some(Empty {}))).unwrap()),
        Err(Error::Protocol(_))
    ));
    assert!(matches!(
        to_vec(&ObjectArray(vec![()])),
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        from_slice::<ObjectArray<Vec<()>>>(&to_vec(&ObjectArray(vec![Empty {}])).unwrap()),
        Err(Error::Protocol(_))
    ));
    assert!(matches!(
        to_vec(&CountedValues(vec![()])),
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        from_slice::<CountedValues<Vec<()>>>(&to_vec(&CountedValues(vec![false])).unwrap()),
        Err(Error::Protocol(_))
    ));
}

#[test]
fn tuple_struct_newtype_and_explicit_empty_kinds() {
    let value = Newtype(Pair(128, String::new()));
    let mut old = Encoder::new();
    old.object(|e| {
        e.u32(128).unwrap();
        e.string("")
    })
    .unwrap();
    assert_eq!(to_vec(&value).unwrap(), old.finish());
    assert_eq!(
        from_slice::<Newtype>(&to_vec(&value).unwrap()).unwrap(),
        value
    );
    assert_eq!(to_vec(&ByteArray(&[] as &[u8])).unwrap(), [0xc4]);
    assert_eq!(to_vec(&ObjectArray(Vec::<Empty>::new())).unwrap(), [0xc0]);
    assert_eq!(to_vec(&Guid([0; 16])).unwrap(), [0x4c]);
    assert_ne!(
        to_vec(&ByteArray([1; 16])).unwrap(),
        to_vec(&Guid([1; 16])).unwrap()
    );
    assert!(to_vec(&ObjectArray(vec![1u32])).is_err());
    let mut e = Encoder::new();
    e.object_array(&[()], |_, _| Ok(())).unwrap();
    assert!(from_slice::<ObjectArray<Vec<u32>>>(&e.finish()).is_err());
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
struct GuidField(#[serde(with = "guid")] [u8; 16]);

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct GuidRecord {
    before: u32,
    #[serde(with = "guid")]
    guid: [u8; 16],
    after: bool,
}

#[test]
fn guid_field_adapter_preserves_native_metadata_bytes_and_inline_framing() {
    for value in [
        [0; 16],
        [
            0x78, 0x56, 0x34, 0x12, 0xbc, 0x9a, 0xf0, 0xde, 0x1f, 0x2f, 0x3f, 0x00, 0x80, 0xff,
            0x01, 0x02,
        ],
    ] {
        let field = GuidField(value);
        let bytes = to_vec(&field).unwrap();
        assert_eq!(bytes, to_vec(&Guid(value)).unwrap());
        if value == [0; 16] {
            assert_eq!(bytes, [0x4c]);
        } else {
            assert_eq!(bytes[0], 0x0c);
            assert_eq!(&bytes[1..], value);
        }
        assert_eq!(from_slice::<GuidField>(&bytes).unwrap(), field);
        let record = GuidRecord {
            before: u32::MAX,
            guid: value,
            after: true,
        };
        let mut native = Encoder::new();
        native
            .object(|e| {
                e.u32(record.before).unwrap();
                e.guid(&value).unwrap();
                e.boolean(record.after).unwrap();
                Ok(())
            })
            .unwrap();
        let bytes = to_vec(&record).unwrap();
        assert_eq!(bytes, native.finish());
        assert_eq!(from_slice::<GuidRecord>(&bytes).unwrap(), record);
        let mut inline = Encoder::new();
        inline.object(|e| to_fields(e, &record)).unwrap();
        assert_eq!(inline.finish(), bytes);
        let mut decoder = Decoder::new(&bytes);
        assert_eq!(decoder.object(from_fields::<GuidRecord>).unwrap(), record);
        decoder.finish().unwrap();
    }
}

#[test]
fn guid_field_adapter_rejects_wrong_native_metadata_and_lengths() {
    for bytes in [
        to_vec(&ByteArray([1; 16])).unwrap(),
        to_vec(&ByteArray(Vec::<u8>::new())).unwrap(),
        to_vec(&1u32).unwrap(),
        to_vec(&true).unwrap(),
        vec![0x8c],
        vec![0xcc],
    ] {
        assert!(matches!(
            from_slice::<GuidField>(&bytes),
            Err(Error::Protocol(_))
        ));
    }
    for length in 0..16 {
        let mut bytes = vec![0x0c];
        bytes.extend(std::iter::repeat_n(1, length));
        assert!(from_slice::<GuidField>(&bytes).is_err());
    }
    for mut bytes in [vec![0x4c], to_vec(&Guid([1; 16])).unwrap()] {
        bytes.push(1);
        assert!(from_slice::<GuidField>(&bytes).is_err());
    }
    let mut native = Encoder::new();
    native
        .object(|e| {
            e.u32(1).unwrap();
            e.byte_array(&[1; 16])?;
            e.boolean(true).unwrap();
            Ok(())
        })
        .unwrap();
    assert!(from_slice::<GuidRecord>(&native.finish()).is_err());
}

#[test]
fn guid_field_adapter_reads_human_readable_raw_arrays() {
    use ::serde::de::value::{Error, SeqDeserializer};

    let value = std::array::from_fn(|i| i as u8);
    let input = SeqDeserializer::<_, Error>::new(value.into_iter());
    assert_eq!(guid::deserialize(input).unwrap(), value);
    for length in [0, 15, 17] {
        let input = SeqDeserializer::<_, Error>::new(vec![1u8; length].into_iter());
        assert!(guid::deserialize(input).is_err());
    }
    let input = SeqDeserializer::<_, Error>::new(vec![256u16; 16].into_iter());
    assert!(guid::deserialize(input).is_err());
}

#[test]
fn field_bridges_preserve_pointer_tags_scopes_and_continuation() {
    let mut e = Encoder::new();
    assert!(to_fields(&mut e, &row()).is_err());
    e.object(|e| {
        e.pointer(None, |_| panic!("null callback"))?;
        e.pointer(Some(&1i32.to_le_bytes()), |e| {
            e.i64(1).unwrap();
            to_fields(e, &row())?;
            e.next_scope()?;
            to_fields(e, &Pair(7, "derived".into()))
        })?;
        e.boolean(true).unwrap();
        Ok(())
    })
    .unwrap();
    let bytes = e.finish();
    let mut d = Decoder::new(&bytes);
    assert!(from_fields::<Row>(&mut d).is_err());
    d.object(|d| {
        assert!(d.pointer::<()>(|_, _| panic!("null callback"))?.is_none());
        assert!(d
            .pointer(|d, tag| {
                assert_eq!(tag, 1i32.to_le_bytes());
                assert_eq!(d.i64()?, 1);
                assert_eq!(from_fields::<Row>(d)?, row());
                d.next_scope()?;
                assert_eq!(from_fields::<Pair>(d)?, Pair(7, "derived".into()));
                Ok(())
            })?
            .is_some());
        assert!(d.boolean()?);
        Ok(())
    })
    .unwrap();
    d.finish().unwrap();
}

#[derive(Serialize)]
struct Bad {
    good: u32,
    bad: f32,
}
#[test]
fn native_double_golden_zero_ieee_truncation_and_unknown_tail() {
    for value in [
        0.0,
        -0.0,
        1.0,
        -123.5,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NAN,
    ] {
        let mut e = Encoder::new();
        e.f64(value).unwrap();
        let bytes = e.finish();
        if value == 0.0 {
            assert_eq!(bytes, [0x4b]);
        } else {
            assert_eq!(bytes[0], 0x0b);
            assert_eq!(&bytes[1..], &value.to_le_bytes());
        }
        let mut d = Decoder::new(&bytes);
        let decoded = d.f64().unwrap();
        if value.is_nan() {
            assert!(decoded.is_nan());
        } else {
            assert_eq!(decoded, value);
        }
        d.finish().unwrap();
        for n in 0..bytes.len() {
            assert!(Decoder::new(&bytes[..n]).f64().is_err());
        }
    }
    #[derive(Serialize, Deserialize)]
    struct Double {
        value: f64,
    }
    let bytes = to_vec(&Double { value: 731.0 }).unwrap();
    assert_eq!(from_slice::<Double>(&bytes).unwrap().value, 731.0);
    #[derive(Deserialize)]
    struct Older {}
    from_slice::<Older>(&bytes).unwrap();
}
#[test]
fn failed_fields_and_nested_objects_roll_back_prior_bytes_and_depth() {
    let mut e = Encoder::new();
    e.object(|e| {
        e.u32(9).unwrap();
        assert!(matches!(
            to_fields(e, &Bad { good: 1, bad: 3.0 }),
            Err(Error::InvalidInput(_))
        ));
        to_fields(e, &Pair(7, "after".into()))
    })
    .unwrap();
    let mut old = Encoder::new();
    old.object(|e| {
        e.u32(9).unwrap();
        e.u32(7).unwrap();
        e.string("after")
    })
    .unwrap();
    assert_eq!(e.finish(), old.finish());
    assert!(to_vec(&Bad { good: 1, bad: 0.0 }).is_err());
}

#[test]
fn generated_display_is_bounded_before_buffering_and_preserves_native_bytes() {
    struct Generated {
        text: &'static str,
        count: usize,
        writes: Cell<usize>,
        swallow: bool,
    }
    impl fmt::Display for Generated {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            for _ in 0..self.count {
                self.writes.set(self.writes.get() + 1);
                let result = f.write_str(self.text);
                if !self.swallow {
                    result?;
                }
            }
            Ok(())
        }
    }
    impl Serialize for Generated {
        fn serialize<S: ::serde::Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error> {
            serializer.collect_str(self)
        }
    }
    for (text, count) in [
        ("a", MAX_STRING_UNITS),
        ("é", MAX_STRING_UNITS),
        ("🦀", MAX_STRING_UNITS / 2),
    ] {
        let value = Generated {
            text,
            count,
            writes: Cell::new(0),
            swallow: false,
        };
        let bytes = to_vec(&value).unwrap();
        assert_eq!(bytes, to_vec(&text.repeat(count)).unwrap());
        let limits = Limits {
            max_bytes: bytes.len(),
            ..Limits::default()
        };
        let over = Generated {
            count: count + 1,
            ..value
        };
        assert!(matches!(
            to_vec_with_limits(&over, limits),
            Err(Error::ResourceLimit(_))
        ));
        assert_eq!(over.writes.get(), count * 2 + 1); // valid call then early rejected call
    }
    let generated = Generated {
        text: "a",
        count: 1_000_000,
        writes: Cell::new(0),
        swallow: false,
    };
    assert!(to_vec_with_limits(
        &generated,
        Limits {
            max_bytes: 1 + unsigned_payload_len(MAX_STRING_UNITS as u64) + MAX_STRING_UNITS * 2,
            ..Limits::default()
        }
    )
    .is_err());
    assert_eq!(generated.writes.get(), MAX_STRING_UNITS + 1);
    // An oversized single write must fail before copying or reserving a buffer.
    let mut bounded = BoundedText::new(MAX_STRING_UNITS);
    assert!(bounded
        .write_str(&"a".repeat(MAX_STRING_UNITS * 3 + 1))
        .is_err());
    assert_eq!(bounded.text.capacity(), 0);
    assert!(bounded.text.is_empty());
    #[derive(Serialize)]
    struct Fields<'a> {
        first: u32,
        text: &'a Generated,
    }
    let swallowed = Generated {
        text: "a",
        count: MAX_STRING_UNITS + 1,
        writes: Cell::new(0),
        swallow: true,
    };
    let limits = Limits {
        max_bytes: 64,
        ..Limits::default()
    };
    assert!(to_vec_with_limits(&swallowed, limits).is_err());
    let mut e = Encoder::with_limits(limits);
    e.object(|e| {
        e.u32(5).unwrap();
        assert!(to_fields(
            e,
            &Fields {
                first: 1,
                text: &swallowed
            }
        )
        .is_err());
        to_fields(e, &Pair(2, "after".into()))
    })
    .unwrap();
    let mut old = Encoder::new();
    old.object(|e| {
        e.u32(5).unwrap();
        e.u32(2).unwrap();
        e.string("after")
    })
    .unwrap();
    assert_eq!(e.finish(), old.finish());
}

fn unsupported<T: Serialize + for<'de> Deserialize<'de>>(value: &T) {
    assert!(matches!(to_vec(value), Err(Error::InvalidInput(_))));
    assert!(matches!(from_slice::<T>(&[]), Err(Error::Protocol(_))));
}
#[derive(Serialize, Deserialize)]
enum Enum {
    Unit,
    Newtype(u32),
    Tuple(u32, u32),
    Struct { value: u32 },
}
#[derive(Serialize, Deserialize)]
struct Unit;
#[test]
fn unsupported_standard_serde_shapes_fail_in_both_directions() {
    unsupported(&1u8);
    unsupported(&1i8);
    unsupported(&1i16);
    unsupported(&1u128);
    unsupported(&1i128);
    unsupported(&1.0f32);
    unsupported(&'x');
    unsupported(&Unit);
    unsupported(&None::<u32>);
    unsupported(&Some(1u32));
    unsupported(&vec![1u32]);
    unsupported(&Vec::<u32>::new());
    unsupported(&[1u32; 2]);
    unsupported(&(1u32, 2u32));
    unsupported(&std::collections::BTreeMap::<String, u32>::new());
    unsupported(&Enum::Unit);
    unsupported(&Enum::Newtype(1));
    unsupported(&Enum::Tuple(1, 2));
    unsupported(&Enum::Struct { value: 1 });
    struct Any;
    impl<'de> Deserialize<'de> for Any {
        fn deserialize<D: ::serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Any;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("anything")
                }
            }
            d.deserialize_any(V)
        }
    }
    assert!(matches!(from_slice::<Any>(&[]), Err(Error::Protocol(_))));
    assert!(matches!(
        <Error as ::serde::ser::Error>::custom("custom"),
        Error::InvalidInput(_)
    ));
    assert!(matches!(
        <Error as ::serde::de::Error>::custom("custom"),
        Error::Protocol(_)
    ));
}

#[test]
fn legacy_field_ceilings_do_not_reject_native_values() {
    let text = "🦀".repeat(MAX_STRING_UNITS / 2) + "a";
    assert_eq!(from_slice::<String>(&to_vec(&text).unwrap()).unwrap(), text);
    let bytes = ByteArray(vec![1; MAX_COLLECTION_COUNT + 1]);
    assert_eq!(
        from_slice::<ByteArray>(&to_vec(&bytes).unwrap()).unwrap(),
        bytes
    );
    let objects = ObjectArray(
        (0..=MAX_COLLECTION_COUNT)
            .map(|_| Empty {})
            .collect::<Vec<_>>(),
    );
    assert_eq!(
        from_slice::<ObjectArray<Vec<Empty>>>(&to_vec(&objects).unwrap()).unwrap(),
        objects
    );
    let tag = vec![0x1f; MAX_COLLECTION_COUNT + 1];
    let mut e = Encoder::new();
    e.typed_object(&tag, |e| to_fields(e, &row())).unwrap();
    let bytes = e.finish();
    let mut d = Decoder::new(&bytes);
    d.typed_object(|d, t| {
        assert_eq!(t, tag);
        assert_eq!(from_fields::<Row>(d)?, row());
        Ok(())
    })
    .unwrap();
    d.finish().unwrap();
    // Counts outside the supplied extent still fail before allocation.
    for data in [
        &[0x84, 0xa0, 0x01][..],
        &[0x80, 0xa0, 0x01],
        &[0x84, 0x01],
        &[0x80, 0x01],
    ] {
        assert!(from_slice::<ByteArray>(data).is_err());
        assert!(from_slice::<ObjectArray<Vec<Empty>>>(data).is_err());
    }
}

struct Nested(usize);
impl Serialize for Nested {
    fn serialize<S: ::serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let mut s = s.serialize_struct("Nested", usize::from(self.0 > 1))?;
        if self.0 > 1 {
            s.serialize_field("child", &Nested(self.0 - 1))?;
        }
        s.end()
    }
}
struct ReadNested<const N: usize>;
impl<'de, const N: usize> Deserialize<'de> for ReadNested<N> {
    fn deserialize<D: ::serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V(usize);
        impl<'de> Visitor<'de> for V {
            type Value = ();
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("nested objects")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> std::result::Result<(), A::Error> {
                if self.0 > 1 {
                    a.next_element_seed(Seed(self.0 - 1))?
                        .ok_or_else(|| ::serde::de::Error::custom("missing child"))?;
                }
                Ok(())
            }
        }
        struct Seed(usize);
        impl<'de> DeserializeSeed<'de> for Seed {
            type Value = ();
            fn deserialize<D: ::serde::Deserializer<'de>>(
                self,
                d: D,
            ) -> std::result::Result<(), D::Error> {
                d.deserialize_tuple_struct("Nested", usize::from(self.0 > 1), V(self.0))
            }
        }
        d.deserialize_tuple_struct("Nested", usize::from(N > 1), V(N))?;
        Ok(Self)
    }
}
#[test]
fn depth_exact_and_over_bound_and_skipping() {
    let limits = Limits {
        max_depth: MAX_DEPTH,
        ..Limits::default()
    };
    let bytes = to_vec_with_limits(&Nested(MAX_DEPTH), limits).unwrap();
    from_slice_with_limits::<ReadNested<MAX_DEPTH>>(&bytes, limits).unwrap();
    from_slice_with_limits::<Empty>(&bytes, limits).unwrap(); // bounded unknown-tail skip
    assert!(to_vec_with_limits(&Nested(MAX_DEPTH + 1), limits).is_err());
    // Independently wrap the valid fixture in one extent-correct object.
    let mut too_deep = vec![0; 9];
    too_deep[1..5].copy_from_slice(&((bytes.len() + 11) as u32).to_le_bytes());
    too_deep.push(0x1f);
    too_deep.extend(bytes);
    too_deep.extend([0x2f, 0x3f]);
    assert!(from_slice_with_limits::<ReadNested<33>>(&too_deep, limits).is_err());
    assert!(from_slice_with_limits::<Empty>(&too_deep, limits).is_err());

    let bytes = to_vec(&Nested(101)).unwrap();
    from_slice::<ReadNested<101>>(&bytes).unwrap();
    from_slice::<Empty>(&bytes).unwrap();
}

struct Fill(usize);
impl Serialize for Fill {
    fn serialize<S: ::serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let mut s = s.serialize_struct("Fill", self.0)?;
        for _ in 0..self.0 {
            s.serialize_field("zero", &0u32)?;
        }
        s.end()
    }
}
#[test]
fn object_size_accounting_exact_and_over_bound() {
    let limits = Limits {
        max_bytes: MAX_OBJECT_SIZE + 1,
        ..Limits::default()
    };
    let exact = to_vec_with_limits(&Fill(MAX_OBJECT_SIZE - 11), limits).unwrap();
    assert_eq!(exact.len(), MAX_OBJECT_SIZE + 1);
    // Empty derived schema exercises validated typed skipping of all remaining fields.
    from_slice::<Empty>(&exact).unwrap();
    assert!(to_vec_with_limits(&Fill(MAX_OBJECT_SIZE - 10), limits).is_err());
    let mut over = exact;
    over[1..5].copy_from_slice(&((MAX_OBJECT_SIZE + 1) as u32).to_le_bytes());
    assert!(from_slice::<Empty>(&over).is_err());
}

#[test]
fn byte_budget_replaces_legacy_per_object_size_ceiling() {
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Large {
        text: String,
    }
    let rows = ObjectArray(
        (0..65)
            .map(|_| Large {
                text: "a".repeat(MAX_STRING_UNITS),
            })
            .collect::<Vec<_>>(),
    );
    let mut old = Encoder::new();
    old.object_array(&rows.0, |e, row| e.string(&row.text))
        .unwrap();
    let bytes = to_vec(&rows).unwrap();
    assert!(bytes.len() > MAX_OBJECT_SIZE);
    assert_eq!(bytes, old.finish());
    assert_eq!(from_slice::<ObjectArray<Vec<Large>>>(&bytes).unwrap(), rows);
    #[derive(Serialize)]
    struct Enclosing<'a> {
        rows: ObjectArray<&'a [Large]>,
    }
    let enclosed = to_vec(&Enclosing {
        rows: ObjectArray(&rows.0),
    })
    .unwrap();
    let mut old = Encoder::new();
    old.object(|e| e.object_array(&rows.0, |e, row| e.string(&row.text)))
        .unwrap();
    assert_eq!(enclosed, old.finish());
    let limits = Limits {
        max_bytes: enclosed.len() - 1,
        ..Limits::default()
    };
    assert!(to_vec_with_limits(
        &Enclosing {
            rows: ObjectArray(&rows.0)
        },
        limits
    )
    .is_err());
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Suffix {
    first: u32,
    suffix: String,
}
#[test]
fn missing_truncated_wrong_metadata_and_supported_unknown_tails() {
    let mut e = Encoder::new();
    e.object(|e| {
        e.u32(1).unwrap();
        Ok(())
    })
    .unwrap();
    assert!(from_slice::<Suffix>(&e.finish()).is_err());
    let mut e = Encoder::new();
    e.object(|e| {
        e.u32(1).unwrap();
        e.boolean(true).unwrap();
        Ok(())
    })
    .unwrap();
    assert!(from_slice::<Suffix>(&e.finish()).is_err());
    let mut e = Encoder::new();
    e.object(|e| {
        to_fields(e, &Pair(1, "tail".into()))?;
        e.next_scope()?;
        e.byte_array(&[0x1f, 0x2f, 0x3f])
    })
    .unwrap();
    assert_eq!(
        from_slice::<Pair>(&e.finish()).unwrap(),
        Pair(1, "tail".into())
    );
    for data in [
        &[0x8d, 0x01, 0x00, 0xd8][..],
        &[0x08, 0xff, 0xff, 0xff, 0xff, 0x7f],
        &[0x09, 0x80],
        &[0x84, 0x02, 0x01],
    ] {
        assert!(from_slice::<String>(data).is_err());
        assert!(from_slice::<u32>(data).is_err());
        assert!(from_slice::<ByteArray>(data).is_err());
    }
    assert_eq!(from_slice::<i32>(&[0x07, 0xff, 0x7f]).unwrap(), -1);
    assert_eq!(from_slice::<u32>(&[0x08, 0x80, 0x00]).unwrap(), 0);
    assert_eq!(from_slice::<String>(&[0x8d, 0x00]).unwrap(), "");
    assert_eq!(
        from_slice::<ByteArray>(&[0x84, 0x00]).unwrap(),
        ByteArray(vec![])
    );
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct BaseFields {
    kind: i64,
    fields: Inline<Pair>,
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct DerivedFields {
    base: Inline<BaseFields>,
    extra: Derived<Row>,
}
#[derive(Debug, PartialEq)]
enum Dynamic {
    Base(BaseFields),
    Derived(DerivedFields),
}
impl Serialize for Dynamic {
    fn serialize<S: ::serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Base(fields) => fields.serialize(s),
            Self::Derived(fields) => fields.serialize(s),
        }
    }
}
impl NativeType for Dynamic {
    fn type_info(&self) -> Result<&[u8]> {
        Ok(match self {
            Self::Base(_) => &[1, 0, 0, 0],
            Self::Derived(_) => &[2, 0, 0, 0],
        })
    }
    fn deserialize_fields<'de, D: ::serde::Deserializer<'de>>(
        tag: &[u8],
        d: D,
    ) -> std::result::Result<Self, D::Error> {
        match tag {
            [1, 0, 0, 0] => {
                let value = BaseFields::deserialize(d)?;
                if value.kind != 1 {
                    return Err(::serde::de::Error::custom("tag/kind mismatch"));
                }
                Ok(Self::Base(value))
            }
            [2, 0, 0, 0] => {
                let value = DerivedFields::deserialize(d)?;
                if value.base.0.kind != 2 {
                    return Err(::serde::de::Error::custom("tag/kind mismatch"));
                }
                Ok(Self::Derived(value))
            }
            _ => Err(::serde::de::Error::custom("unknown dynamic type")),
        }
    }
}
fn dynamic(derived: bool) -> Dynamic {
    let base = BaseFields {
        kind: if derived { 2 } else { 1 },
        fields: Inline(Pair(7, "base".into())),
    };
    if derived {
        Dynamic::Derived(DerivedFields {
            base: Inline(base),
            extra: Derived(row()),
        })
    } else {
        Dynamic::Base(base)
    }
}
fn write_dynamic(e: &mut Encoder, derived: bool) -> Result<()> {
    e.i64(if derived { 2 } else { 1 }).unwrap();
    e.u32(7).unwrap();
    e.string("base")?;
    if derived {
        e.next_scope()?;
        write_row(e, &row())?;
    }
    Ok(())
}

#[test]
fn native_adapters_match_manual_pointer_tags_scopes_and_counted_strings() {
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Slot {
        value: Pointer<Typed<Dynamic>>,
    }
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Payload {
        prefix: Inline<Pair>,
        pointers: ObjectArray<Vec<Slot>>,
        strings: CountedStrings<Vec<String>>,
        suffix: Trailing<bool>,
    }
    let value = Payload {
        prefix: Inline(Pair(5, "inline".into())),
        pointers: ObjectArray(vec![
            Slot {
                value: Pointer(None),
            },
            Slot {
                value: Pointer(Some(Typed(dynamic(false)))),
            },
            Slot {
                value: Pointer(Some(Typed(dynamic(true)))),
            },
        ]),
        strings: CountedStrings(vec!["a".into(), "".into(), "b".into()]),
        suffix: Trailing(Some(true)),
    };
    let mut e = Encoder::new();
    e.object(|e| {
        e.u32(5).unwrap();
        e.string("inline")?;
        e.object_array(&[0, 1, 2], |e, kind| {
            if *kind == 0 {
                e.pointer(None, |_| unreachable!())
            } else {
                e.pointer(Some(&i32::to_le_bytes(*kind)), |e| {
                    write_dynamic(e, *kind == 2)
                })
            }
        })?;
        e.u32(3).unwrap();
        e.string("a")?;
        e.string("")?;
        e.string("b")?;
        e.boolean(true).unwrap();
        Ok(())
    })
    .unwrap();
    let bytes = to_vec(&value).unwrap();
    assert_eq!(bytes, e.finish());
    assert_eq!(from_slice::<Payload>(&bytes).unwrap(), value);
    for end in 0..bytes.len() {
        assert!(from_slice::<Payload>(&bytes[..end]).is_err());
    }
    for derived in [false, true] {
        let value = Typed(dynamic(derived));
        let mut e = Encoder::new();
        e.typed_object(value.0.type_info().unwrap(), |e| write_dynamic(e, derived))
            .unwrap();
        assert_eq!(to_vec(&value).unwrap(), e.finish());
        assert_eq!(
            from_slice::<Typed<Dynamic>>(&to_vec(&value).unwrap()).unwrap(),
            value
        );
    }
    let array = ObjectArray(vec![Typed(dynamic(false)), Typed(dynamic(true))]);
    assert_eq!(
        from_slice::<ObjectArray<Vec<Typed<Dynamic>>>>(&to_vec(&array).unwrap()).unwrap(),
        array
    );
}

#[test]
fn typed_dispatch_rejects_unknown_tags_mismatched_kinds_and_missing_derived_scope() {
    for (tag, kind, derived) in [(1i32, 2i64, false), (3, 3, false), (2, 2, false)] {
        let mut e = Encoder::new();
        e.pointer(Some(&tag.to_le_bytes()), |e| {
            e.i64(kind).unwrap();
            e.u32(7).unwrap();
            e.string("base")?;
            if derived {
                e.next_scope()?;
                write_row(e, &row())?;
            }
            Ok(())
        })
        .unwrap();
        assert!(from_slice::<Pointer<Typed<Dynamic>>>(&e.finish()).is_err());
    }
    let mut e = Encoder::new();
    e.pointer(Some(&[1, 0, 0]), |e| write_dynamic(e, false))
        .unwrap();
    assert!(from_slice::<Pointer<Typed<Dynamic>>>(&e.finish()).is_err());
    let mut e = Encoder::new();
    e.pointer(Some(&[1, 0, 0, 0]), |e| {
        e.u32(1).unwrap();
        e.string("plain")
    })
    .unwrap();
    assert!(from_slice::<Pointer<Pair>>(&e.finish()).is_err());
    assert_eq!(from_slice::<Pointer<Pair>>(&[0x41]).unwrap(), Pointer(None));
}

#[test]
fn optional_derived_only_defaults_when_the_entire_scope_is_absent() {
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Base {
        n: i64,
    }
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Versioned {
        base: Inline<Base>,
        extra: OptionalDerived<Base>,
    }
    #[derive(Serialize)]
    struct Extended<T> {
        base: Inline<Base>,
        extra: Derived<T>,
    }

    let base = || Base { n: 4 };
    for extra in [None, Some(base())] {
        let expected = if extra.is_some() {
            to_vec(&Extended {
                base: Inline(base()),
                extra: Derived(base()),
            })
            .unwrap()
        } else {
            to_vec(&base()).unwrap()
        };
        let value = Versioned {
            base: Inline(base()),
            extra: OptionalDerived(extra),
        };
        assert_eq!(to_vec(&value).unwrap(), expected);
        assert_eq!(from_slice::<Versioned>(&expected).unwrap(), value);
        for end in 0..expected.len() {
            assert!(from_slice::<Versioned>(&expected[..end]).is_err());
        }
    }
    let empty = Extended {
        base: Inline(base()),
        extra: Derived(Empty {}),
    };
    assert!(from_slice::<Versioned>(&to_vec(&empty).unwrap()).is_err());
}

#[test]
fn trailing_fields_distinguish_absence_null_and_invalid_present_data() {
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Versioned {
        first: u32,
        text: Trailing<String>,
        pointer: Trailing<Pointer<Empty>>,
    }
    for value in [
        Versioned {
            first: 1,
            text: Trailing(None),
            pointer: Trailing(None),
        },
        Versioned {
            first: 1,
            text: Trailing(Some("".into())),
            pointer: Trailing(None),
        },
        Versioned {
            first: 1,
            text: Trailing(Some("present".into())),
            pointer: Trailing(Some(Pointer(None))),
        },
        Versioned {
            first: 1,
            text: Trailing(Some("present".into())),
            pointer: Trailing(Some(Pointer(Some(Empty {})))),
        },
    ] {
        let bytes = to_vec(&value).unwrap();
        assert_eq!(from_slice::<Versioned>(&bytes).unwrap(), value);
        for end in 0..bytes.len() {
            assert!(from_slice::<Versioned>(&bytes[..end]).is_err());
        }
    }
    let mut e = Encoder::new();
    e.object(|e| {
        e.u32(1).unwrap();
        e.boolean(true).unwrap();
        Ok(())
    })
    .unwrap();
    assert!(from_slice::<Versioned>(&e.finish()).is_err());
    let mut e = Encoder::new();
    e.object(|e| {
        e.u32(1).unwrap();
        e.string("present")?;
        e.boolean(true).unwrap();
        Ok(())
    })
    .unwrap();
    assert!(from_slice::<Versioned>(&e.finish()).is_err());
    assert!(to_vec(&Inline(Pair(1, "".into()))).is_err());
    assert!(to_vec(&Derived(row())).is_err());
    assert!(to_vec(&Trailing(Some(1u32))).is_err());
    assert!(from_slice::<Inline<Pair>>(&[]).is_err());
    assert!(from_slice::<Derived<Row>>(&[]).is_err());
    assert!(from_slice::<Trailing<u32>>(&[]).is_err());
}

#[test]
fn counted_strings_enforce_scalar_kind_counts_and_extent() {
    for count in [0, MAX_COLLECTION_COUNT, MAX_COLLECTION_COUNT + 1] {
        let value = CountedStrings(vec!["".to_string(); count]);
        assert_eq!(
            from_slice::<CountedStrings<Vec<String>>>(&to_vec(&value).unwrap()).unwrap(),
            value
        );
    }
    assert!(to_vec(&CountedStrings(vec![1u32])).is_err());
    let mut e = Encoder::new();
    e.u32((MAX_COLLECTION_COUNT + 1) as u32).unwrap();
    assert!(from_slice::<CountedStrings<Vec<String>>>(&e.finish()).is_err());
    let mut e = Encoder::new();
    e.u32(2).unwrap();
    e.string("").unwrap();
    assert!(from_slice::<CountedStrings<Vec<String>>>(&e.finish()).is_err());
    let mut e = Encoder::new();
    e.u32(1).unwrap();
    e.boolean(true).unwrap();
    assert!(from_slice::<CountedStrings<Vec<String>>>(&e.finish()).is_err());
    let bytes = to_vec(&CountedStrings(vec![""])).unwrap();
    assert!(from_slice::<CountedStrings<Vec<u32>>>(&bytes).is_err());
}

#[test]
fn adapter_failures_roll_back_and_preserve_depth_limits() {
    #[derive(Serialize)]
    struct BadDerived {
        first: u32,
        bad: Derived<ByteArray>,
    }
    let mut e = Encoder::new();
    e.object(|e| {
        assert!(to_fields(
            e,
            &BadDerived {
                first: 1,
                bad: Derived(ByteArray(vec![0]))
            }
        )
        .is_err());
        assert!(to_fields(e, &Pointer(Some(1u32))).is_err());
        assert!(to_fields(e, &CountedStrings(vec![1u32])).is_err());
        to_fields(e, &Pair(2, "after".into()))
    })
    .unwrap();
    assert_eq!(
        from_slice::<Pair>(&e.finish()).unwrap(),
        Pair(2, "after".into())
    );

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct NestedPointer {
        next: Pointer<Box<NestedPointer>>,
    }
    let mut value = NestedPointer {
        next: Pointer(None),
    };
    for _ in 1..MAX_DEPTH {
        value = NestedPointer {
            next: Pointer(Some(Box::new(value))),
        };
    }
    let limits = Limits {
        max_depth: MAX_DEPTH,
        ..Limits::default()
    };
    let bytes = to_vec_with_limits(&value, limits).unwrap();
    assert_eq!(from_slice::<NestedPointer>(&bytes).unwrap(), value);
    value = NestedPointer {
        next: Pointer(Some(Box::new(value))),
    };
    assert!(to_vec_with_limits(&value, limits).is_err());
}

#[derive(Debug, PartialEq)]
struct OpaqueTagged {
    tag: Vec<u8>,
    fields: Pair,
}
impl Serialize for OpaqueTagged {
    fn serialize<S: ::serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        self.fields.serialize(s)
    }
}
impl NativeType for OpaqueTagged {
    fn type_info(&self) -> Result<&[u8]> {
        Ok(&self.tag)
    }
    fn deserialize_fields<'de, D: ::serde::Deserializer<'de>>(
        tag: &[u8],
        d: D,
    ) -> std::result::Result<Self, D::Error> {
        Ok(Self {
            tag: tag.to_vec(),
            fields: Pair::deserialize(d)?,
        })
    }
}

#[test]
fn raw_tagged_derived_fields_match_native_bytes_and_retain_bounded_tags() {
    for tag in [
        vec![],
        vec![7],
        16i32.to_le_bytes().to_vec(),
        vec![0x1f; MAX_COLLECTION_COUNT],
    ] {
        let value = RawTagged {
            type_info: tag,
            value: Pair(7, "raw tag".into()),
        };
        let mut native = Encoder::new();
        native
            .typed_object(&value.type_info, |e| {
                e.u32(7).unwrap();
                e.string("raw tag")
            })
            .unwrap();
        let bytes = to_vec(&value).unwrap();
        assert_eq!(bytes, native.finish());
        assert_eq!(from_slice::<RawTagged<Pair>>(&bytes).unwrap(), value);
        for end in [0, 1, 9, bytes.len() - 1] {
            assert!(from_slice::<RawTagged<Pair>>(&bytes[..end]).is_err());
        }
        if value.type_info.len() == MAX_COLLECTION_COUNT {
            let mut oversized = bytes;
            assert_eq!(&oversized[9..11], &[0xa0, 0x00]);
            oversized[10] = 1;
            assert!(from_slice::<RawTagged<Pair>>(&oversized).is_err());
        }
    }
}

#[test]
fn raw_tagged_pointers_arrays_and_fields_preserve_object_boundaries() {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Fields {
        first: u32,
        pointer: Pointer<RawTagged<Pair>>,
        array: ObjectArray<Vec<RawTagged<Pair>>>,
        tail: bool,
    }
    for present in [false, true] {
        let tagged = || RawTagged {
            type_info: vec![1, 2, 3],
            value: Pair(8, "nested".into()),
        };
        let value = Fields {
            first: 7,
            pointer: Pointer(present.then(tagged)),
            array: ObjectArray(vec![tagged()]),
            tail: true,
        };
        let mut native = Encoder::new();
        native
            .object(|e| {
                e.u32(7).unwrap();
                e.pointer(present.then_some(&[1, 2, 3][..]), |e| {
                    e.u32(8).unwrap();
                    e.string("nested")
                })?;
                e.object_array_header(1)?;
                e.typed_object(&[1, 2, 3], |e| {
                    e.u32(8).unwrap();
                    e.string("nested")
                })?;
                e.boolean(true).unwrap();
                Ok(())
            })
            .unwrap();
        let bytes = to_vec(&value).unwrap();
        assert_eq!(bytes, native.finish());
        assert_eq!(from_slice::<Fields>(&bytes).unwrap(), value);
    }
    let invalid = RawTagged {
        type_info: vec![0; MAX_COLLECTION_COUNT + 1],
        value: Pair(8, "invalid".into()),
    };
    let limits = Limits {
        max_bytes: MAX_COLLECTION_COUNT,
        ..Limits::default()
    };
    assert!(to_vec_with_limits(&invalid, limits).is_err());
    let invalid = Fields {
        first: 7,
        pointer: Pointer(Some(invalid)),
        array: ObjectArray(vec![]),
        tail: true,
    };
    let mut native = Encoder::with_limits(limits);
    native
        .object(|e| {
            assert!(to_fields(e, &invalid).is_err());
            to_fields(e, &Pair(9, "after".into()))
        })
        .unwrap();
    assert_eq!(
        from_slice::<Pair>(&native.finish()).unwrap(),
        Pair(9, "after".into())
    );
}

#[test]
fn empty_object_array_requires_the_exact_empty_array_field() {
    assert_eq!(to_vec(&EmptyObjectArray).unwrap(), [0xc0]);
    assert_eq!(
        from_slice::<EmptyObjectArray>(&[0xc0]).unwrap(),
        EmptyObjectArray
    );
    for bytes in [
        vec![],
        to_vec(&ByteArray(Vec::<u8>::new())).unwrap(),
        to_vec(&false).unwrap(),
        to_vec(&ObjectArray(vec![Empty {}])).unwrap(),
    ] {
        assert!(from_slice::<EmptyObjectArray>(&bytes).is_err());
    }
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Fields {
        first: u32,
        empty: EmptyObjectArray,
        tail: bool,
    }
    let fields = Fields {
        first: 7,
        empty: EmptyObjectArray,
        tail: true,
    };
    let mut native = Encoder::new();
    native
        .object(|e| {
            e.u32(7).unwrap();
            e.object_array::<()>(&[], |_, _| unreachable!())?;
            e.boolean(true).unwrap();
            Ok(())
        })
        .unwrap();
    let bytes = to_vec(&fields).unwrap();
    assert_eq!(bytes, native.finish());
    assert_eq!(from_slice::<Fields>(&bytes).unwrap(), fields);
}

#[test]
fn typed_adapters_enforce_raw_tag_bounds_and_rollback_nested_pointer_failures() {
    for len in [0, MAX_COLLECTION_COUNT] {
        let value = Typed(OpaqueTagged {
            tag: vec![0x1f; len],
            fields: Pair(1, "ok".into()),
        });
        let bytes = to_vec(&value).unwrap();
        assert_eq!(from_slice::<Typed<OpaqueTagged>>(&bytes).unwrap(), value);
        if len == MAX_COLLECTION_COUNT {
            let mut oversized = bytes;
            assert_eq!(&oversized[9..11], &[0xa0, 0x00]);
            oversized[10] = 1;
            assert!(from_slice::<Typed<OpaqueTagged>>(&oversized).is_err());
        }
    }
    #[derive(Serialize)]
    struct Fields {
        first: u32,
        value: Pointer<Typed<OpaqueTagged>>,
    }
    for (tag, text) in [
        (vec![0; MAX_COLLECTION_COUNT + 1], "ok".into()),
        (vec![1], "x".repeat(MAX_STRING_UNITS + 1)),
    ] {
        let mut e = Encoder::with_limits(Limits {
            max_bytes: MAX_COLLECTION_COUNT,
            ..Limits::default()
        });
        e.object(|e| {
            assert!(to_fields(
                e,
                &Fields {
                    first: 1,
                    value: Pointer(Some(Typed(OpaqueTagged {
                        tag,
                        fields: Pair(1, text)
                    }))),
                }
            )
            .is_err());
            to_fields(e, &Pair(2, "after".into()))
        })
        .unwrap();
        assert_eq!(
            from_slice::<Pair>(&e.finish()).unwrap(),
            Pair(2, "after".into())
        );
    }
}

#[test]
fn derived_adapter_skips_supported_unknown_base_fields_before_entering_next_scope() {
    let mut e = Encoder::new();
    e.typed_object(&2i32.to_le_bytes(), |e| {
        e.i64(2).unwrap();
        e.u32(7).unwrap();
        e.string("base")?;
        e.boolean(true).unwrap();
        e.next_scope()?;
        write_row(e, &row())
    })
    .unwrap();
    assert_eq!(
        from_slice::<Typed<Dynamic>>(&e.finish()).unwrap(),
        Typed(dynamic(true))
    );
}

impl NativeType for Fill {
    fn type_info(&self) -> Result<&[u8]> {
        Ok(&[1, 0, 0, 0])
    }
    fn deserialize_fields<'de, D: ::serde::Deserializer<'de>>(
        tag: &[u8],
        d: D,
    ) -> std::result::Result<Self, D::Error> {
        if tag != 1i32.to_le_bytes() {
            return Err(::serde::de::Error::custom("invalid fill tag"));
        }
        Empty::deserialize(d)?;
        Ok(Fill(0))
    }
}

#[test]
fn pointer_and_typed_object_framing_count_toward_byte_limit() {
    let limits = Limits {
        max_bytes: MAX_OBJECT_SIZE + 2,
        ..Limits::default()
    };
    let exact = to_vec_with_limits(&Pointer(Some(Fill(MAX_OBJECT_SIZE - 11))), limits).unwrap();
    assert_eq!(exact.len(), MAX_OBJECT_SIZE + 2);
    from_slice::<Pointer<Empty>>(&exact).unwrap();
    assert!(to_vec_with_limits(&Pointer(Some(Fill(MAX_OBJECT_SIZE - 10))), limits).is_err());
    let exact =
        to_vec_with_limits(&Pointer(Some(Typed(Fill(MAX_OBJECT_SIZE - 16)))), limits).unwrap();
    assert_eq!(exact.len(), MAX_OBJECT_SIZE + 2);
    from_slice::<Pointer<Typed<Fill>>>(&exact).unwrap();
    assert!(to_vec_with_limits(&Pointer(Some(Typed(Fill(MAX_OBJECT_SIZE - 15)))), limits).is_err());
}
