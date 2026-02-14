# Task 03: Serialization Pipeline

**Phase**: 1 - Foundation
**Depends on**: 02 (Core types)
**Blocks**: 04
**Estimated size**: Small PR

---

## Objective

Implement the serialization/deserialization helpers with the format byte prefix pattern. All data that flows into and out of SQLite BLOBs goes through this pipeline.

## What to Implement

### `ferrite-core/src/serde.rs`

#### Format Constants
```rust
const FORMAT_JSON: u8 = 0x01;
const FORMAT_MSGPACK: u8 = 0x02;
```

#### Serialize Function
```rust
pub fn serialize<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let mut buf = vec![FORMAT_MSGPACK];
    rmp_serde::encode::write_named(&mut buf, value)
        .map_err(|e| DurableError::Serialization(e.to_string()))?;
    Ok(buf)
}
```

Uses MessagePack with **named fields** (`write_named`). This is critical for schema evolution -- adding a new field with `#[serde(default)]` is backward compatible, and unknown fields are ignored on deserialization.

#### Deserialize Function
```rust
pub fn deserialize<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    if data.is_empty() {
        return Err(DurableError::Serialization("empty data".into()));
    }
    match data[0] {
        FORMAT_JSON => serde_json::from_slice(&data[1..])
            .map_err(|e| DurableError::Serialization(e.to_string())),
        FORMAT_MSGPACK => rmp_serde::from_slice(&data[1..])
            .map_err(|e| DurableError::Serialization(e.to_string())),
        byte => Err(DurableError::Serialization(
            format!("unknown serialization format byte: 0x{byte:02x}")
        )),
    }
}
```

The dual-format support allows migration: old data serialized as JSON can still be read after switching to MessagePack.

#### Why Named Fields Matter

```rust
// Version 1 of a struct
#[derive(Serialize, Deserialize)]
struct StepOutput {
    value: String,
}

// Version 2 adds a field
#[derive(Serialize, Deserialize)]
struct StepOutput {
    value: String,
    #[serde(default)]
    metadata: Option<HashMap<String, String>>,  // new field
}
```

With named fields, v2 code can deserialize v1 data (the `metadata` field defaults to `None`). Positional encoding would break on field addition.

## Acceptance Criteria

- [ ] `serialize()` produces bytes with `0x02` prefix (MessagePack named)
- [ ] `deserialize()` reads both `0x01` (JSON) and `0x02` (MessagePack) prefixed data
- [ ] Round-trip test: `deserialize(serialize(value)) == value` for various types
- [ ] Schema evolution test: serialize with v1 struct, deserialize with v2 struct (new field with `#[serde(default)]`)
- [ ] Error on empty data
- [ ] Error on unknown format byte
- [ ] Error messages are descriptive
- [ ] Performance: serialization of a typical step output (1KB struct) is under 10us
