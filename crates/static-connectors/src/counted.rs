//! Counts the bytes that a value writes while a serializer takes it.

use serde::{Serialize, Serializer, ser};
use std::cell::Cell;

/// The bytes that a text, a byte string, an array or a map takes beside its contents.
const OFFSET_BYTES: usize = 4;

/// A value that adds the bytes of its copy to a counter while it is serialized.
///
/// The count is what the serializer receives, and not the memory that the value holds. The two
/// differ for values that share memory: an element of a VARIANT holds its whole document, and the
/// equal texts of an ARRAY can be one text in memory.
pub(crate) struct Counted<'a, T: ?Sized> {
    /// The value.
    value: &'a T,
    /// The counter.
    bytes: &'a Cell<usize>,
}

impl<'a, T: ?Sized> Counted<'a, T> {
    /// Returns `value`, which adds its bytes to `bytes` each time it is serialized.
    pub(crate) fn new(value: &'a T, bytes: &'a Cell<usize>) -> Self {
        Self { value, bytes }
    }
}

impl<T: Serialize + ?Sized> Serialize for Counted<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.value.serialize(Counter {
            inner: serializer,
            bytes: self.bytes,
        })
    }
}

/// A serializer that counts the bytes of each value and passes the value to `inner`.
struct Counter<'a, S> {
    /// The serializer that takes the values.
    inner: S,
    /// The bytes of the values so far.
    bytes: &'a Cell<usize>,
}

impl<'a, S> Counter<'a, S> {
    /// Adds `bytes` to the counter.
    fn add(&self, bytes: usize) {
        self.bytes.set(self.bytes.get() + bytes);
    }

    /// Returns a serializer that passes the elements of an array, map or struct to `inner`.
    fn contents<C>(bytes: &'a Cell<usize>, inner: C) -> Counter<'a, C> {
        let contents = Counter { inner, bytes };
        contents.add(OFFSET_BYTES);
        contents
    }
}

/// Passes on values of a fixed width.
macro_rules! fixed_width {
    ($($method:ident($type:ty)),* $(,)?) => {
        $(fn $method(self, value: $type) -> Result<S::Ok, S::Error> {
            self.add(size_of::<$type>());
            self.inner.$method(value)
        })*
    };
}

impl<'a, S: Serializer> Serializer for Counter<'a, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Counter<'a, S::SerializeSeq>;
    type SerializeTuple = Counter<'a, S::SerializeTuple>;
    type SerializeTupleStruct = Counter<'a, S::SerializeTupleStruct>;
    type SerializeTupleVariant = Counter<'a, S::SerializeTupleVariant>;
    type SerializeMap = Counter<'a, S::SerializeMap>;
    type SerializeStruct = Counter<'a, S::SerializeStruct>;
    type SerializeStructVariant = Counter<'a, S::SerializeStructVariant>;

    fixed_width! {
        serialize_bool(bool),
        serialize_i8(i8),
        serialize_i16(i16),
        serialize_i32(i32),
        serialize_i64(i64),
        serialize_i128(i128),
        serialize_u8(u8),
        serialize_u16(u16),
        serialize_u32(u32),
        serialize_u64(u64),
        serialize_u128(u128),
        serialize_f32(f32),
        serialize_f64(f64),
        serialize_char(char),
    }

    fn serialize_str(self, value: &str) -> Result<S::Ok, S::Error> {
        self.add(OFFSET_BYTES + value.len());
        self.inner.serialize_str(value)
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<S::Ok, S::Error> {
        self.add(OFFSET_BYTES + value.len());
        self.inner.serialize_bytes(value)
    }

    // A value without contents counts one byte, so that the count also limits the number of values.

    fn serialize_none(self) -> Result<S::Ok, S::Error> {
        self.add(1);
        self.inner.serialize_none()
    }

    fn serialize_unit(self) -> Result<S::Ok, S::Error> {
        self.add(1);
        self.inner.serialize_unit()
    }

    fn serialize_unit_struct(self, name: &'static str) -> Result<S::Ok, S::Error> {
        self.add(1);
        self.inner.serialize_unit_struct(name)
    }

    fn serialize_unit_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
    ) -> Result<S::Ok, S::Error> {
        self.add(1);
        self.inner.serialize_unit_variant(name, index, variant)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<S::Ok, S::Error> {
        self.inner.serialize_some(&Counted::new(value, self.bytes))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        self.inner
            .serialize_newtype_struct(name, &Counted::new(value, self.bytes))
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        let value = Counted::new(value, self.bytes);
        self.inner
            .serialize_newtype_variant(name, index, variant, &value)
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, S::Error> {
        Ok(Self::contents(self.bytes, self.inner.serialize_seq(len)?))
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, S::Error> {
        Ok(Self::contents(self.bytes, self.inner.serialize_tuple(len)?))
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, S::Error> {
        let inner = self.inner.serialize_tuple_struct(name, len)?;
        Ok(Self::contents(self.bytes, inner))
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, S::Error> {
        let inner = self
            .inner
            .serialize_tuple_variant(name, index, variant, len)?;
        Ok(Self::contents(self.bytes, inner))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, S::Error> {
        Ok(Self::contents(self.bytes, self.inner.serialize_map(len)?))
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, S::Error> {
        let inner = self.inner.serialize_struct(name, len)?;
        Ok(Self::contents(self.bytes, inner))
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, S::Error> {
        let inner = self
            .inner
            .serialize_struct_variant(name, index, variant, len)?;
        Ok(Self::contents(self.bytes, inner))
    }

    fn is_human_readable(&self) -> bool {
        self.inner.is_human_readable()
    }
}

/// Passes on the elements of an array or a tuple.
macro_rules! elements {
    ($($trait:ident::$method:ident),* $(,)?) => {
        $(impl<S: ser::$trait> ser::$trait for Counter<'_, S> {
            type Ok = S::Ok;
            type Error = S::Error;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), S::Error> {
                self.inner.$method(&Counted::new(value, self.bytes))
            }

            fn end(self) -> Result<S::Ok, S::Error> {
                self.inner.end()
            }
        })*
    };
}

elements! {
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field,
}

/// Passes on the fields of a struct. The names of the fields do not count.
macro_rules! fields {
    ($($trait:ident),* $(,)?) => {
        $(impl<S: ser::$trait> ser::$trait for Counter<'_, S> {
            type Ok = S::Ok;
            type Error = S::Error;

            fn serialize_field<T: Serialize + ?Sized>(
                &mut self,
                name: &'static str,
                value: &T,
            ) -> Result<(), S::Error> {
                self.inner
                    .serialize_field(name, &Counted::new(value, self.bytes))
            }

            fn skip_field(&mut self, name: &'static str) -> Result<(), S::Error> {
                self.inner.skip_field(name)
            }

            fn end(self) -> Result<S::Ok, S::Error> {
                self.inner.end()
            }
        })*
    };
}

fields! { SerializeStruct, SerializeStructVariant }

impl<S: ser::SerializeMap> ser::SerializeMap for Counter<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), S::Error> {
        self.inner.serialize_key(&Counted::new(key, self.bytes))
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), S::Error> {
        self.inner.serialize_value(&Counted::new(value, self.bytes))
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        self.inner.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Returns the bytes that `value` counts, after it checks that the serializer receives the
    /// same value as without the counter.
    fn count(value: &impl Serialize) -> usize {
        let bytes = Cell::new(0);
        let counted = serde_json::to_string(&Counted::new(value, &bytes)).unwrap();
        assert_eq!(counted, serde_json::to_string(value).unwrap());
        bytes.get()
    }

    /// Each kind of value counts its own bytes at any depth, and reaches the serializer unchanged.
    #[test]
    fn a_value_counts_what_it_writes() {
        #[derive(Serialize)]
        struct Unit;
        #[derive(Serialize)]
        struct Newtype(u16);
        #[derive(Serialize)]
        struct Pair(u8, i16);
        #[derive(Serialize)]
        struct Row {
            id: i64,
            tags: Vec<&'static str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            note: Option<&'static str>,
        }
        #[derive(Serialize)]
        enum Choice {
            Nothing,
            One(u32),
            Two(u8, u8),
            Named { x: f32 },
        }

        assert_eq!(count(&true), 1);
        assert_eq!((count(&1i8), count(&1i16), count(&1i32)), (1, 2, 4));
        assert_eq!((count(&1u64), count(&1i128), count(&1u128)), (8, 16, 16));
        assert_eq!((count(&1.5f32), count(&1.5f64), count(&'x')), (4, 8, 4));
        assert_eq!((count(&"abc"), count(&"")), (7, 4));
        assert_eq!((count(&None::<i64>), count(&Some(1i64))), (1, 8));
        assert_eq!((count(&()), count(&Unit), count(&Newtype(1))), (1, 1, 2));
        assert_eq!((count(&Pair(1, 2)), count(&(1u8, 2i16))), (7, 7));
        assert_eq!(count(&vec![vec!["ab"], vec![]]), 4 + (4 + 4 + 2) + 4);
        assert_eq!(count(&BTreeMap::from([("k", 1i32)])), 4 + 5 + 4);

        // The names of the columns do not count.
        let row = |note| Row {
            id: 1,
            tags: vec!["a", "bc"],
            note,
        };
        assert_eq!(count(&row(None)), 4 + 8 + (4 + 5 + 6));
        assert_eq!(count(&row(Some("d"))), count(&row(None)) + 5);

        assert_eq!((count(&Choice::Nothing), count(&Choice::One(1))), (1, 4));
        assert_eq!(count(&Choice::Two(1, 2)), 4 + 2);
        assert_eq!(count(&Choice::Named { x: 1.5 }), 4 + 4);
    }

    /// A byte string counts its length.
    #[test]
    fn a_byte_string_counts_its_length() {
        struct Bytes(&'static [u8]);
        impl Serialize for Bytes {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_bytes(self.0)
            }
        }
        assert_eq!(count(&Bytes(b"abc")), 7);
    }
}
