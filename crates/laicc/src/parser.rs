//! Parser: `.laic` source → AST.

use pest::Parser;
use pest_derive::Parser;

use crate::ast::*;

#[derive(Parser)]
#[grammar = "laic.pest"]
struct LaicParser;

/// Parse a `.laic` source string into a [`LaicFile`] AST.
pub fn parse(source: &str) -> std::result::Result<LaicFile, String> {
    let pairs = LaicParser::parse(Rule::file, source).map_err(|e| format!("{}", e))?;

    let file_pair = pairs.into_iter().next().unwrap(); // Rule::file
    parse_file(file_pair)
}

fn parse_file(pair: pest::iterators::Pair<Rule>) -> std::result::Result<LaicFile, String> {
    let mut version = String::new();
    let mut skills = Vec::new();

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::version_decl => {
                version = parse_version_decl(inner)?;
            }
            Rule::skill_def => {
                skills.push(parse_skill_def(inner)?);
            }
            Rule::EOI => {}
            _ => {}
        }
    }

    Ok(LaicFile { version, skills })
}

fn parse_version_decl(pair: pest::iterators::Pair<Rule>) -> std::result::Result<String, String> {
    let inner = pair.into_inner().next().unwrap(); // string_literal
    Ok(strip_quotes(inner.as_str()))
}

fn parse_skill_def(pair: pest::iterators::Pair<Rule>) -> std::result::Result<SkillDef, String> {
    let mut inner = pair.into_inner();

    let name = inner.next().unwrap().as_str().to_string(); // ident
    let id = parse_id_decl(inner.next().unwrap())?;
    let input = parse_struct_def(inner.next().unwrap())?;
    let output = parse_struct_def(inner.next().unwrap())?;

    let errors = match inner.next() {
        Some(p) if p.as_rule() == Rule::error_def => parse_error_def(p)?,
        _ => Vec::new(),
    };

    Ok(SkillDef {
        name,
        id,
        input,
        output,
        errors,
    })
}

fn parse_id_decl(pair: pest::iterators::Pair<Rule>) -> std::result::Result<String, String> {
    let inner = pair.into_inner().next().unwrap(); // string_literal
    Ok(strip_quotes(inner.as_str()))
}

fn parse_struct_def(pair: pest::iterators::Pair<Rule>) -> std::result::Result<StructDef, String> {
    let mut inner = pair.into_inner();
    let name = inner.next().unwrap().as_str().to_string(); // ident
    let mut fields = Vec::new();

    for field_pair in inner {
        if field_pair.as_rule() == Rule::field_def {
            fields.push(parse_field_def(field_pair)?);
        }
    }

    Ok(StructDef { name, fields })
}

fn parse_field_def(pair: pest::iterators::Pair<Rule>) -> std::result::Result<FieldDef, String> {
    let mut inner = pair.into_inner();

    let name = inner.next().unwrap().as_str().to_string(); // ident
    let ty = parse_laic_type(inner.next().unwrap())?;

    let default = match inner.next() {
        Some(p) if p.as_rule() == Rule::default_value => {
            let lit_pair = p.into_inner().next().unwrap(); // literal
            Some(parse_literal(lit_pair)?)
        }
        _ => None,
    };

    Ok(FieldDef { name, ty, default })
}

fn parse_laic_type(pair: pest::iterators::Pair<Rule>) -> std::result::Result<LaicType, String> {
    // For parameterized types (tensor, list, optional), pest creates inner pairs.
    // For primitive type keywords, there are no inner pairs.
    let mut inner = pair.clone().into_inner();

    match inner.next() {
        Some(inner_pair) => match inner_pair.as_rule() {
            Rule::tensor_type => parse_tensor_type(inner_pair),
            Rule::list_type => parse_list_type(inner_pair),
            Rule::optional_type => parse_optional_type(inner_pair),
            Rule::map_type => parse_map_type(inner_pair),
            _ => parse_primitive_type(pair.as_str().trim()),
        },
        None => parse_primitive_type(pair.as_str().trim()),
    }
}

fn parse_primitive_type(s: &str) -> std::result::Result<LaicType, String> {
    match s {
        "string" => Ok(LaicType::String),
        "bytes" => Ok(LaicType::Bytes),
        "bool" => Ok(LaicType::Bool),
        "i8" => Ok(LaicType::I8),
        "i16" => Ok(LaicType::I16),
        "i32" => Ok(LaicType::I32),
        "i64" => Ok(LaicType::I64),
        "u8" => Ok(LaicType::U8),
        "f32" => Ok(LaicType::F32),
        "f64" => Ok(LaicType::F64),
        other => Err(format!("Unknown type: {}", other)),
    }
}

fn parse_list_type(pair: pest::iterators::Pair<Rule>) -> std::result::Result<LaicType, String> {
    let inner = pair.into_inner().next().unwrap(); // laic_type
    let elem_type = parse_laic_type(inner)?;
    Ok(LaicType::List(Box::new(elem_type)))
}

fn parse_optional_type(pair: pest::iterators::Pair<Rule>) -> std::result::Result<LaicType, String> {
    let inner = pair.into_inner().next().unwrap(); // laic_type
    let elem_type = parse_laic_type(inner)?;
    Ok(LaicType::Optional(Box::new(elem_type)))
}

fn parse_map_type(pair: pest::iterators::Pair<Rule>) -> std::result::Result<LaicType, String> {
    let mut inner = pair.into_inner();
    let key_type = parse_laic_type(inner.next().unwrap())?;
    let value_type = parse_laic_type(inner.next().unwrap())?;
    Ok(LaicType::Map(Box::new(key_type), Box::new(value_type)))
}

fn parse_tensor_type(pair: pest::iterators::Pair<Rule>) -> std::result::Result<LaicType, String> {
    let mut inner = pair.into_inner();

    let dtype_pair = inner.next().unwrap(); // tensor_dtype
    let dtype = match dtype_pair.as_str() {
        "f32" => TensorElementType::F32,
        "f64" => TensorElementType::F64,
        "i8" => TensorElementType::I8,
        "i16" => TensorElementType::I16,
        "i32" => TensorElementType::I32,
        "i64" => TensorElementType::I64,
        "u8" => TensorElementType::U8,
        "bool" => TensorElementType::Bool,
        other => return Err(format!("Unknown tensor dtype: {}", other)),
    };

    let dim_list = inner.next().unwrap(); // dim_list
    let dims = parse_dim_list(dim_list)?;

    Ok(LaicType::Tensor { dtype, dims })
}

fn parse_dim_list(
    pair: pest::iterators::Pair<Rule>,
) -> std::result::Result<Vec<Dimension>, String> {
    let mut dims = Vec::new();
    for dim_pair in pair.into_inner() {
        if dim_pair.as_rule() == Rule::dimension {
            dims.push(parse_dimension(dim_pair)?);
        }
    }
    Ok(dims)
}

fn parse_dimension(pair: pest::iterators::Pair<Rule>) -> std::result::Result<Dimension, String> {
    // The dimension rule: integer | "_" | ident
    // "_" is a literal string match so it doesn't create an inner pair
    let mut inner_iter = pair.clone().into_inner();

    match inner_iter.next() {
        Some(inner) => match inner.as_rule() {
            Rule::integer => {
                let n: usize = inner
                    .as_str()
                    .parse()
                    .map_err(|e| format!("Invalid dimension: {}", e))?;
                Ok(Dimension::Fixed(n))
            }
            Rule::ident => Ok(Dimension::Dynamic(Some(inner.as_str().to_string()))),
            _ => Err(format!("Unexpected dimension rule: {:?}", inner.as_rule())),
        },
        None => {
            // No inner pairs means it matched the "_" literal
            if pair.as_str().trim() == "_" {
                Ok(Dimension::Dynamic(None))
            } else {
                Err(format!("Unexpected dimension token: {}", pair.as_str()))
            }
        }
    }
}

fn parse_error_def(
    pair: pest::iterators::Pair<Rule>,
) -> std::result::Result<Vec<ErrorVariant>, String> {
    let mut variants = Vec::new();
    for variant_pair in pair.into_inner() {
        if variant_pair.as_rule() == Rule::error_variant {
            variants.push(parse_error_variant(variant_pair)?);
        }
    }
    Ok(variants)
}

fn parse_error_variant(
    pair: pest::iterators::Pair<Rule>,
) -> std::result::Result<ErrorVariant, String> {
    let mut inner = pair.into_inner();
    let name = inner.next().unwrap().as_str().to_string();
    let code_str = inner.next().unwrap().as_str();
    let code: u16 = code_str
        .parse()
        .map_err(|_| format!("Invalid error code: {}", code_str))?;
    Ok(ErrorVariant { name, code })
}

fn parse_literal(pair: pest::iterators::Pair<Rule>) -> std::result::Result<Literal, String> {
    let inner = pair.into_inner().next().unwrap();
    match inner.as_rule() {
        Rule::string_literal => Ok(Literal::String(strip_quotes(inner.as_str()))),
        Rule::float_literal => {
            let f: f64 = inner
                .as_str()
                .parse()
                .map_err(|e| format!("Invalid float: {}", e))?;
            Ok(Literal::Float(f))
        }
        Rule::integer_literal => {
            let i: i64 = inner
                .as_str()
                .parse()
                .map_err(|e| format!("Invalid integer: {}", e))?;
            Ok(Literal::Integer(i))
        }
        Rule::bool_literal => match inner.as_str() {
            "true" => Ok(Literal::Bool(true)),
            "false" => Ok(Literal::Bool(false)),
            other => Err(format!("Invalid bool: {}", other)),
        },
        _ => Err(format!("Unexpected literal: {:?}", inner.as_rule())),
    }
}

fn strip_quotes(s: &str) -> String {
    // Remove surrounding double quotes
    s.trim_matches('"').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_minimal() {
        let src = r#"
            version "1.0.0";
            skill echo {
                id = "echo";
                input EchoInput {
                    text: string;
                }
                output EchoOutput {
                    text: string;
                }
            }
        "#;
        let file = parse(src).unwrap();
        assert_eq!(file.version, "1.0.0");
        assert_eq!(file.skills.len(), 1);
        assert_eq!(file.skills[0].name, "echo");
        assert_eq!(file.skills[0].id, "echo");
        assert_eq!(file.skills[0].input.name, "EchoInput");
        assert_eq!(file.skills[0].input.fields.len(), 1);
        assert_eq!(file.skills[0].output.name, "EchoOutput");
        assert_eq!(file.skills[0].output.fields.len(), 1);
    }

    #[test]
    fn test_parse_with_errors() {
        let src = r#"
            version "1.0.0";
            skill test_skill {
                id = "test";
                input TestInput {
                    value: i32;
                }
                output TestOutput {
                    result: string;
                }
                error {
                    NOT_FOUND = 1;
                    INVALID = 2;
                }
            }
        "#;
        let file = parse(src).unwrap();
        assert_eq!(file.skills[0].errors.len(), 2);
        assert_eq!(file.skills[0].errors[0].name, "NOT_FOUND");
        assert_eq!(file.skills[0].errors[0].code, 1);
        assert_eq!(file.skills[0].errors[1].name, "INVALID");
        assert_eq!(file.skills[0].errors[1].code, 2);
    }

    #[test]
    fn test_parse_defaults() {
        let src = r#"
            version "1.0.0";
            skill echo {
                id = "echo";
                input EchoInput {
                    text: string;
                    model: string = "default";
                    max_tokens: i32 = 512;
                    verbose: bool = false;
                }
                output EchoOutput {
                    text: string;
                }
            }
        "#;
        let file = parse(src).unwrap();
        let fields = &file.skills[0].input.fields;
        assert_eq!(fields.len(), 4);
        assert!(fields[0].default.is_none());
        assert_eq!(
            fields[1].default,
            Some(Literal::String("default".to_string()))
        );
        assert_eq!(fields[2].default, Some(Literal::Integer(512)));
        assert_eq!(fields[3].default, Some(Literal::Bool(false)));
    }

    #[test]
    fn test_parse_tensor_type() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput {
                    embedding: tensor<f32>[768];
                    image: tensor<f32>[3, 224, 224];
                    dynamic: tensor<f64>[_];
                    mixed: tensor<i32>[_, 768];
                }
                output TestOutput {
                    result: tensor<f32>[768];
                }
            }
        "#;
        let file = parse(src).unwrap();
        let fields = &file.skills[0].input.fields;

        // tensor<f32>[768]
        match &fields[0].ty {
            LaicType::Tensor { dtype, dims } => {
                assert_eq!(*dtype, TensorElementType::F32);
                assert_eq!(dims, &[Dimension::Fixed(768)]);
            }
            other => panic!("Expected Tensor, got {:?}", other),
        }

        // tensor<f32>[3, 224, 224]
        match &fields[1].ty {
            LaicType::Tensor { dtype, dims } => {
                assert_eq!(*dtype, TensorElementType::F32);
                assert_eq!(
                    dims,
                    &[
                        Dimension::Fixed(3),
                        Dimension::Fixed(224),
                        Dimension::Fixed(224)
                    ]
                );
            }
            other => panic!("Expected Tensor, got {:?}", other),
        }

        // tensor<f64>[_]
        match &fields[2].ty {
            LaicType::Tensor { dtype, dims } => {
                assert_eq!(*dtype, TensorElementType::F64);
                assert_eq!(dims, &[Dimension::Dynamic(None)]);
            }
            other => panic!("Expected Tensor, got {:?}", other),
        }

        // tensor<i32>[_, 768]
        match &fields[3].ty {
            LaicType::Tensor { dtype, dims } => {
                assert_eq!(*dtype, TensorElementType::I32);
                assert_eq!(dims, &[Dimension::Dynamic(None), Dimension::Fixed(768)]);
            }
            other => panic!("Expected Tensor, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_named_dimension() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput {
                    data: tensor<f32>[batch, seq_len];
                }
                output TestOutput {
                    result: tensor<f32>[batch, seq_len];
                }
            }
        "#;
        let file = parse(src).unwrap();
        match &file.skills[0].input.fields[0].ty {
            LaicType::Tensor { dims, .. } => {
                assert_eq!(
                    dims,
                    &[
                        Dimension::Dynamic(Some("batch".to_string())),
                        Dimension::Dynamic(Some("seq_len".to_string()))
                    ]
                );
            }
            other => panic!("Expected Tensor, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_all_primitive_types() {
        let src = r#"
            version "1.0.0";
            skill types {
                id = "types";
                input AllTypes {
                    a: string;
                    b: bytes;
                    c: bool;
                    d: i8;
                    e: i16;
                    f: i32;
                    g: i64;
                    h: u8;
                    i: f32;
                    j: f64;
                }
                output AllTypesOut {
                    x: string;
                }
            }
        "#;
        let file = parse(src).unwrap();
        let fields = &file.skills[0].input.fields;
        assert_eq!(fields.len(), 10);
        assert_eq!(fields[0].ty, LaicType::String);
        assert_eq!(fields[1].ty, LaicType::Bytes);
        assert_eq!(fields[2].ty, LaicType::Bool);
        assert_eq!(fields[3].ty, LaicType::I8);
        assert_eq!(fields[4].ty, LaicType::I16);
        assert_eq!(fields[5].ty, LaicType::I32);
        assert_eq!(fields[6].ty, LaicType::I64);
        assert_eq!(fields[7].ty, LaicType::U8);
        assert_eq!(fields[8].ty, LaicType::F32);
        assert_eq!(fields[9].ty, LaicType::F64);
    }

    #[test]
    fn test_parse_comment() {
        let src = r#"
            // This is a comment
            version "1.0.0";
            // Another comment
            skill echo {
                id = "echo"; // inline comment
                input EchoInput {
                    text: string;
                }
                output EchoOutput {
                    text: string;
                }
            }
        "#;
        let file = parse(src).unwrap();
        assert_eq!(file.skills.len(), 1);
    }

    #[test]
    fn test_parse_multi_skill() {
        let src = r#"
            version "2.0.0";
            skill first {
                id = "first-skill";
                input FirstInput { x: i32; }
                output FirstOutput { y: i32; }
            }
            skill second {
                id = "second-skill";
                input SecondInput { a: string; }
                output SecondOutput { b: string; }
                error {
                    OOPS = 42;
                }
            }
        "#;
        let file = parse(src).unwrap();
        assert_eq!(file.version, "2.0.0");
        assert_eq!(file.skills.len(), 2);
        assert_eq!(file.skills[0].name, "first");
        assert_eq!(file.skills[0].id, "first-skill");
        assert_eq!(file.skills[1].name, "second");
        assert_eq!(file.skills[1].id, "second-skill");
        assert_eq!(file.skills[1].errors.len(), 1);
        assert_eq!(file.skills[1].errors[0].code, 42);
    }

    #[test]
    fn test_parse_float_default() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput {
                    threshold: f64 = 0.5;
                }
                output TestOutput {
                    result: f64;
                }
            }
        "#;
        let file = parse(src).unwrap();
        assert_eq!(
            file.skills[0].input.fields[0].default,
            Some(Literal::Float(0.5))
        );
    }

    #[test]
    fn test_parse_error_missing_version() {
        let src = r#"
            skill echo {
                id = "echo";
                input EchoInput { text: string; }
                output EchoOutput { text: string; }
            }
        "#;
        assert!(parse(src).is_err());
    }

    #[test]
    fn test_parse_list_type() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { tags: list<string>; }
                output TestOutput { scores: list<f32>; }
            }
        "#;
        let file = parse(src).unwrap();
        match &file.skills[0].input.fields[0].ty {
            LaicType::List(inner) => assert_eq!(**inner, LaicType::String),
            other => panic!("Expected List, got {:?}", other),
        }
        match &file.skills[0].output.fields[0].ty {
            LaicType::List(inner) => assert_eq!(**inner, LaicType::F32),
            other => panic!("Expected List, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_optional_type() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { name: optional<string>; }
                output TestOutput { count: optional<i32>; }
            }
        "#;
        let file = parse(src).unwrap();
        match &file.skills[0].input.fields[0].ty {
            LaicType::Optional(inner) => assert_eq!(**inner, LaicType::String),
            other => panic!("Expected Optional, got {:?}", other),
        }
        match &file.skills[0].output.fields[0].ty {
            LaicType::Optional(inner) => assert_eq!(**inner, LaicType::I32),
            other => panic!("Expected Optional, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_list_of_optional() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { items: list<optional<string>>; }
                output TestOutput { x: i32; }
            }
        "#;
        let file = parse(src).unwrap();
        match &file.skills[0].input.fields[0].ty {
            LaicType::List(inner) => match inner.as_ref() {
                LaicType::Optional(opt_inner) => assert_eq!(**opt_inner, LaicType::String),
                other => panic!("Expected Optional inside List, got {:?}", other),
            },
            other => panic!("Expected List, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_optional_of_list() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { data: optional<list<i32>>; }
                output TestOutput { x: i32; }
            }
        "#;
        let file = parse(src).unwrap();
        match &file.skills[0].input.fields[0].ty {
            LaicType::Optional(inner) => match inner.as_ref() {
                LaicType::List(list_inner) => assert_eq!(**list_inner, LaicType::I32),
                other => panic!("Expected List inside Optional, got {:?}", other),
            },
            other => panic!("Expected Optional, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_all_list_scalar_types() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput {
                    a: list<string>;
                    b: list<bytes>;
                    c: list<bool>;
                    d: list<i8>;
                    e: list<i64>;
                    f: list<f64>;
                    g: list<u8>;
                }
                output TestOutput { x: i32; }
            }
        "#;
        let file = parse(src).unwrap();
        let fields = &file.skills[0].input.fields;
        assert_eq!(fields.len(), 7);
        assert!(matches!(&fields[0].ty, LaicType::List(inner) if **inner == LaicType::String));
        assert!(matches!(&fields[1].ty, LaicType::List(inner) if **inner == LaicType::Bytes));
        assert!(matches!(&fields[2].ty, LaicType::List(inner) if **inner == LaicType::Bool));
        assert!(matches!(&fields[3].ty, LaicType::List(inner) if **inner == LaicType::I8));
        assert!(matches!(&fields[4].ty, LaicType::List(inner) if **inner == LaicType::I64));
        assert!(matches!(&fields[5].ty, LaicType::List(inner) if **inner == LaicType::F64));
        assert!(matches!(&fields[6].ty, LaicType::List(inner) if **inner == LaicType::U8));
    }

    #[test]
    fn test_parse_map_type() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput { meta: map<string, i32>; }
                output TestOutput { labels: map<i32, string>; }
            }
        "#;
        let file = parse(src).unwrap();
        match &file.skills[0].input.fields[0].ty {
            LaicType::Map(key, value) => {
                assert_eq!(**key, LaicType::String);
                assert_eq!(**value, LaicType::I32);
            }
            other => panic!("Expected Map, got {:?}", other),
        }
        match &file.skills[0].output.fields[0].ty {
            LaicType::Map(key, value) => {
                assert_eq!(**key, LaicType::I32);
                assert_eq!(**value, LaicType::String);
            }
            other => panic!("Expected Map, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_map_various_value_types() {
        let src = r#"
            version "1.0.0";
            skill test {
                id = "test";
                input TestInput {
                    a: map<string, string>;
                    b: map<string, f64>;
                    c: map<i32, bool>;
                    d: map<string, bytes>;
                }
                output TestOutput { x: i32; }
            }
        "#;
        let file = parse(src).unwrap();
        let fields = &file.skills[0].input.fields;
        assert_eq!(fields.len(), 4);
        assert!(
            matches!(&fields[0].ty, LaicType::Map(k, v) if **k == LaicType::String && **v == LaicType::String)
        );
        assert!(
            matches!(&fields[1].ty, LaicType::Map(k, v) if **k == LaicType::String && **v == LaicType::F64)
        );
        assert!(
            matches!(&fields[2].ty, LaicType::Map(k, v) if **k == LaicType::I32 && **v == LaicType::Bool)
        );
        assert!(
            matches!(&fields[3].ty, LaicType::Map(k, v) if **k == LaicType::String && **v == LaicType::Bytes)
        );
    }
}
