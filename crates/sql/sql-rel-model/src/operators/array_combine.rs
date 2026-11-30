//! SQL functions that combine two or more arrays at their common element type.
use super::OperatorObject;

pub struct ArrayCombination {
    pub name: &'static str,
    pub registry: &'static str,
    pub key: &'static str,
    pub compares_elements: bool,
}

const FUNCTIONS: &[ArrayCombination] = &[
    ArrayCombination {
        name: "ARRAY_CONCAT",
        registry: "calcite-s1-fixture",
        key: "SqlLibraryOperators.ARRAY_CONCAT",
        compares_elements: false,
    },
    ArrayCombination {
        name: "ARRAY_EXCEPT",
        registry: "feldera-s1-builtins",
        key: "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ArrayExcept#array_except",
        compares_elements: true,
    },
    ArrayCombination {
        name: "ARRAY_INTERSECT",
        registry: "feldera-s1-builtins",
        key: "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ArrayIntersect#array_intersect",
        compares_elements: true,
    },
    ArrayCombination {
        name: "ARRAY_UNION",
        registry: "feldera-s1-builtins",
        key: "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ArrayUnion#array_union",
        compares_elements: true,
    },
];

impl ArrayCombination {
    pub fn named(name: &str) -> Option<&'static Self> {
        FUNCTIONS.iter().find(|op| op.name == name)
    }

    pub fn from_operator(object: &OperatorObject) -> Option<&'static Self> {
        let OperatorObject::Builtin {
            key,
            registry,
            registry_version,
        } = object
        else {
            return None;
        };
        FUNCTIONS
            .iter()
            .find(|op| op.key == key && op.registry == registry && registry_version == "1")
    }

    pub fn accepts_arity(&self, count: usize) -> bool {
        if self.compares_elements {
            count == 2
        } else {
            count >= 1
        }
    }
}
