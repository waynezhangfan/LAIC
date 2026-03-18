//! Semantic validation for parsed LAIC AST.

use crate::ast::*;
use std::collections::HashSet;

/// Validate a parsed [`LaicFile`].
///
/// Returns `Ok(())` if valid, or an error message describing the first problem found.
pub fn validate(file: &LaicFile) -> std::result::Result<(), String> {
    // Version must be non-empty
    if file.version.is_empty() {
        return Err("Version string must not be empty".to_string());
    }

    // Must have at least one skill
    if file.skills.is_empty() {
        return Err("File must contain at least one skill definition".to_string());
    }

    let mut skill_names = HashSet::new();
    let mut skill_ids = HashSet::new();

    for skill in &file.skills {
        // Unique skill names
        if !skill_names.insert(&skill.name) {
            return Err(format!("Duplicate skill name: '{}'", skill.name));
        }

        // Unique skill IDs
        if !skill_ids.insert(&skill.id) {
            return Err(format!("Duplicate skill id: '{}'", skill.id));
        }

        // Skill ID must not be empty
        if skill.id.is_empty() {
            return Err(format!("Skill '{}': id must not be empty", skill.name));
        }

        // Validate input/output structs
        validate_struct(&skill.name, "input", &skill.input)?;
        validate_struct(&skill.name, "output", &skill.output)?;

        // Validate error variants
        validate_errors(&skill.name, &skill.errors)?;
    }

    Ok(())
}

fn validate_struct(
    skill_name: &str,
    direction: &str,
    def: &StructDef,
) -> std::result::Result<(), String> {
    // Struct name must not be empty
    if def.name.is_empty() {
        return Err(format!(
            "Skill '{}': {} struct name must not be empty",
            skill_name, direction
        ));
    }

    // Must have at least one field
    if def.fields.is_empty() {
        return Err(format!(
            "Skill '{}': {} struct '{}' must have at least one field",
            skill_name, direction, def.name
        ));
    }

    let mut field_names = HashSet::new();
    for field in &def.fields {
        // Unique field names
        if !field_names.insert(&field.name) {
            return Err(format!(
                "Skill '{}': duplicate field '{}' in {} struct '{}'",
                skill_name, field.name, direction, def.name
            ));
        }

        // Validate default value type compatibility
        if let Some(ref default) = field.default {
            validate_default_compat(skill_name, &field.name, &field.ty, default)?;
        }

        // Validate field type constraints (parameterized types)
        validate_field_type(skill_name, &field.name, &field.ty)?;
    }

    Ok(())
}

/// Validate parameterized type constraints.
fn validate_field_type(
    skill_name: &str,
    field_name: &str,
    ty: &LaicType,
) -> std::result::Result<(), String> {
    match ty {
        LaicType::Tensor { dims, .. } => {
            if dims.is_empty() {
                return Err(format!(
                    "Skill '{}': tensor field '{}' must have at least one dimension",
                    skill_name, field_name
                ));
            }
        }
        LaicType::List(inner) => {
            // Forbid nested list<list<T>>
            if matches!(inner.as_ref(), LaicType::List(_)) {
                return Err(format!(
                    "Skill '{}': field '{}': nested list<list<T>> is not supported",
                    skill_name, field_name
                ));
            }
            // Forbid list<tensor<...>> with dynamic dimensions (initial version)
            if let LaicType::Tensor { dims, .. } = inner.as_ref() {
                if dims.iter().any(|d| matches!(d, Dimension::Dynamic(_))) {
                    return Err(format!(
                        "Skill '{}': field '{}': list<tensor<...>> with dynamic dimensions is not yet supported",
                        skill_name, field_name
                    ));
                }
            }
            // Forbid list<map<...>> (initial version)
            if matches!(inner.as_ref(), LaicType::Map(_, _)) {
                return Err(format!(
                    "Skill '{}': field '{}': list<map<...>> is not supported in this version",
                    skill_name, field_name
                ));
            }
            // Recursively validate inner type
            validate_field_type(skill_name, field_name, inner)?;
        }
        LaicType::Optional(inner) => {
            // Forbid nested optional<optional<T>>
            if matches!(inner.as_ref(), LaicType::Optional(_)) {
                return Err(format!(
                    "Skill '{}': field '{}': nested optional<optional<T>> is not supported",
                    skill_name, field_name
                ));
            }
            // Forbid optional<tensor<...>> with dynamic dimensions (initial version)
            if let LaicType::Tensor { dims, .. } = inner.as_ref() {
                if dims.iter().any(|d| matches!(d, Dimension::Dynamic(_))) {
                    return Err(format!(
                        "Skill '{}': field '{}': optional<tensor<...>> with dynamic dimensions is not yet supported",
                        skill_name, field_name
                    ));
                }
            }
            // Forbid optional<map<...>> (initial version)
            if matches!(inner.as_ref(), LaicType::Map(_, _)) {
                return Err(format!(
                    "Skill '{}': field '{}': optional<map<...>> is not supported in this version",
                    skill_name, field_name
                ));
            }
            // Recursively validate inner type
            validate_field_type(skill_name, field_name, inner)?;
        }
        LaicType::Map(key, value) => {
            // Key must be hashable: string, bool, or integer types
            match key.as_ref() {
                LaicType::String
                | LaicType::Bool
                | LaicType::I8
                | LaicType::I16
                | LaicType::I32
                | LaicType::I64
                | LaicType::U8 => {}
                _ => {
                    return Err(format!(
                        "Skill '{}': field '{}': map key must be string, bool, or integer type",
                        skill_name, field_name
                    ));
                }
            }
            // Value must be a simple scalar (no tensor, map, list, or optional)
            match value.as_ref() {
                LaicType::String
                | LaicType::Bytes
                | LaicType::Bool
                | LaicType::I8
                | LaicType::I16
                | LaicType::I32
                | LaicType::I64
                | LaicType::U8
                | LaicType::F32
                | LaicType::F64 => {}
                _ => {
                    return Err(format!(
                        "Skill '{}': field '{}': map value must be a scalar type",
                        skill_name, field_name
                    ));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_default_compat(
    skill_name: &str,
    field_name: &str,
    ty: &LaicType,
    default: &Literal,
) -> std::result::Result<(), String> {
    // Complex types cannot have defaults
    match ty {
        LaicType::Tensor { .. }
        | LaicType::List(_)
        | LaicType::Optional(_)
        | LaicType::Bytes
        | LaicType::Map(_, _) => {
            return Err(format!(
                "Skill '{}': field '{}' of type {:?} cannot have a default value",
                skill_name, field_name, ty
            ));
        }
        _ => {}
    }

    let compatible = match (ty, default) {
        (LaicType::String, Literal::String(_)) => true,
        (LaicType::Bool, Literal::Bool(_)) => true,
        (LaicType::I8, Literal::Integer(_)) => true,
        (LaicType::I16, Literal::Integer(_)) => true,
        (LaicType::I32, Literal::Integer(_)) => true,
        (LaicType::I64, Literal::Integer(_)) => true,
        (LaicType::U8, Literal::Integer(_)) => true,
        (LaicType::F32, Literal::Float(_)) => true,
        (LaicType::F32, Literal::Integer(_)) => true, // 512 is valid for f32
        (LaicType::F64, Literal::Float(_)) => true,
        (LaicType::F64, Literal::Integer(_)) => true, // 512 is valid for f64
        _ => false,
    };

    if !compatible {
        return Err(format!(
            "Skill '{}': field '{}' has incompatible default value type",
            skill_name, field_name
        ));
    }

    Ok(())
}

fn validate_errors(skill_name: &str, errors: &[ErrorVariant]) -> std::result::Result<(), String> {
    let mut names = HashSet::new();
    let mut codes = HashSet::new();

    for variant in errors {
        if !names.insert(&variant.name) {
            return Err(format!(
                "Skill '{}': duplicate error name '{}'",
                skill_name, variant.name
            ));
        }

        if variant.code == 0 {
            return Err(format!(
                "Skill '{}': error code must be positive, got 0 for '{}'",
                skill_name, variant.name
            ));
        }

        if !codes.insert(variant.code) {
            return Err(format!(
                "Skill '{}': duplicate error code {} for '{}'",
                skill_name, variant.code, variant.name
            ));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;

    fn parse_and_validate(src: &str) -> std::result::Result<(), String> {
        let file = parse(src)?;
        validate(&file)
    }

    #[test]
    fn test_valid_minimal() {
        let src = r#"
            version "1.0.0";
            skill echo {
                id = "echo";
                input EchoInput { text: string; }
                output EchoOutput { text: string; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_duplicate_skill_name() {
        let src = r#"
            version "1.0.0";
            skill echo {
                id = "echo1";
                input A { x: i32; }
                output B { y: i32; }
            }
            skill echo {
                id = "echo2";
                input C { x: i32; }
                output D { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("Duplicate skill name"), "{}", err);
    }

    #[test]
    fn test_duplicate_skill_id() {
        let src = r#"
            version "1.0.0";
            skill first {
                id = "same-id";
                input A { x: i32; }
                output B { y: i32; }
            }
            skill second {
                id = "same-id";
                input C { x: i32; }
                output D { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("Duplicate skill id"), "{}", err);
    }

    #[test]
    fn test_duplicate_field_name() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: i32; x: string; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("duplicate field 'x'"), "{}", err);
    }

    #[test]
    fn test_duplicate_error_code() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: i32; }
                output TestOutput { y: i32; }
                error {
                    A = 1;
                    B = 1;
                }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("duplicate error code"), "{}", err);
    }

    #[test]
    fn test_incompatible_default() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: i32 = "hello"; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("incompatible default"), "{}", err);
    }

    #[test]
    fn test_integer_default_for_float_is_ok() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: f32 = 512; }
                output TestOutput { y: i32; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_duplicate_error_name() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: i32; }
                output TestOutput { y: i32; }
                error {
                    SAME = 1;
                    SAME = 2;
                }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("duplicate error name"), "{}", err);
    }

    #[test]
    fn test_valid_list_types() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { tags: list<string>; scores: list<f32>; }
                output TestOutput { ids: list<i64>; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_valid_optional_types() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { name: optional<string>; count: optional<i32>; }
                output TestOutput { result: optional<f64>; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_valid_list_of_optional() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { items: list<optional<string>>; }
                output TestOutput { x: i32; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_valid_optional_of_list() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { data: optional<list<i32>>; }
                output TestOutput { x: i32; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_reject_nested_list() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: list<list<i32>>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("nested list<list<T>>"), "{}", err);
    }

    #[test]
    fn test_reject_nested_optional() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: optional<optional<i32>>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("nested optional<optional<T>>"), "{}", err);
    }

    #[test]
    fn test_accept_list_of_tensor() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: list<tensor<f32>[768]>; }
                output TestOutput { y: i32; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_accept_optional_of_tensor() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: optional<tensor<f32>[768]>; }
                output TestOutput { y: i32; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_reject_list_of_tensor_dynamic_dim() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: list<tensor<f32>[_,512]>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("dynamic dimensions"), "{}", err);
    }

    #[test]
    fn test_reject_optional_of_tensor_dynamic_dim() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: optional<tensor<f32>[_,512]>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("dynamic dimensions"), "{}", err);
    }

    #[test]
    fn test_valid_map_types() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput {
                    meta: map<string, string>;
                    scores: map<string, f64>;
                    flags: map<i32, bool>;
                }
                output TestOutput { x: i32; }
            }
        "#;
        parse_and_validate(src).unwrap();
    }

    #[test]
    fn test_reject_map_float_key() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: map<f32, string>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("map key must be"), "{}", err);
    }

    #[test]
    fn test_reject_map_complex_value() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: map<string, list<i32>>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("map value must be a scalar"), "{}", err);
    }

    #[test]
    fn test_reject_nested_map() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: map<string, map<string, i32>>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("map value must be a scalar"), "{}", err);
    }

    #[test]
    fn test_reject_list_of_map() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: list<map<string, i32>>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("list<map<...>>"), "{}", err);
    }

    #[test]
    fn test_reject_optional_of_map() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { x: optional<map<string, i32>>; }
                output TestOutput { y: i32; }
            }
        "#;
        let err = parse_and_validate(src).unwrap_err();
        assert!(err.contains("optional<map<...>>"), "{}", err);
    }
}
