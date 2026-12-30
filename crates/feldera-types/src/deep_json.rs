//! JSON parsing without `serde_json`'s limit of 128 nesting levels.
//!
//! The circuit IR of a large SQL program nests deeper than that limit, and the IR travels
//! inside the program info and the pipeline configuration.

use serde::de::DeserializeOwned;

/// Parses the text `json` as a `T`, however deeply the document nests.
pub fn from_str<T: DeserializeOwned>(json: &str) -> serde_json::Result<T> {
    parse(serde_json::Deserializer::from_str(json))
}

/// Parses the bytes `json` as a `T`, however deeply the document nests.
pub fn from_slice<T: DeserializeOwned>(json: &[u8]) -> serde_json::Result<T> {
    parse(serde_json::Deserializer::from_slice(json))
}

/// Reads one document without the nesting limit; the parser grows its stack on the heap.
fn parse<'de, T: DeserializeOwned>(
    mut deserializer: serde_json::Deserializer<impl serde_json::de::Read<'de>>,
) -> serde_json::Result<T> {
    deserializer.disable_recursion_limit();
    let value = T::deserialize(serde_stacker::Deserializer::new(&mut deserializer))?;
    deserializer.end()?;
    Ok(value)
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{from_slice, from_str};
    use serde_json::Value;

    /// A document of `depth` nested arrays.
    fn nested_arrays(depth: usize) -> String {
        format!("{}{}", "[".repeat(depth), "]".repeat(depth))
    }

    /// A document at the default limit of 128 levels, the first depth `serde_json` refuses, parses.
    #[test]
    fn parses_past_the_default_depth_limit() {
        assert!(serde_json::from_str::<Value>(&nested_arrays(127)).is_ok());
        let json = nested_arrays(128);
        assert!(serde_json::from_str::<Value>(&json).is_err());

        assert_eq!(
            from_slice::<Value>(json.as_bytes()).unwrap(),
            from_str::<Value>(&json).unwrap()
        );
        let mut value: Value = from_str(&json).unwrap();
        let mut depth = 0;
        while let Value::Array(mut items) = value {
            depth += 1;
            value = items.pop().unwrap_or(Value::Null);
        }
        assert_eq!(depth, 128);
    }

    /// Text after the document is an error, as it is for `serde_json::from_str`.
    #[test]
    fn rejects_trailing_characters() {
        let error = from_str::<Value>("[] x").unwrap_err();
        assert_eq!((error.line(), error.column()), (1, 4));
    }
}
