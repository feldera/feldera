//! Serialize checkpoint definitions directly from the validated arena.
use crate::{Circuit, Field, NodeId};
use serde::{Serialize, Serializer, ser::SerializeMap};

struct Definition<'a>(&'a Circuit, NodeId);
struct Property<'a>(&'a Circuit, &'a Field);

impl Serialize for Circuit {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Definition(self, self.root_id()).serialize(serializer)
    }
}

impl Serialize for Definition<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self(circuit, id) = *self;
        let node = &circuit.nodes[&id];
        let mut map = serializer.serialize_map(Some(node.fields.len() + 2))?;
        map.serialize_entry("class", node.class())?;
        map.serialize_entry("id", &id.number())?;
        for (key, field) in node.fields() {
            map.serialize_entry(key, &Property(circuit, field))?;
        }
        map.end()
    }
}

impl Serialize for Property<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self(circuit, field) = *self;
        match field {
            Field::Reference(id) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("node", &id.number())?;
                map.end()
            }
            Field::Definition(id) => Definition(circuit, *id).serialize(serializer),
            Field::Data(value) => value.serialize(serializer),
            Field::Array(items) => {
                serializer.collect_seq(items.iter().map(|field| Property(circuit, field)))
            }
            Field::Object(fields) => serializer.collect_map(
                fields
                    .iter()
                    .map(|(key, field)| (key, Property(circuit, field))),
            ),
        }
    }
}
