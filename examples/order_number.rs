//! A Promote unit as a node loads it: a library exporting it through
//! `xmip_module.h` section 14 by `abi::export_unit!`, the crate's own code
//! holding no `unsafe`. It promotes the text between two `|` as the
//! property its step names, `OrderNumber` where the step names none.

use std::io::Read;

use abi::export::{Call, Promoted, Unit};

struct OrderNumber {
    property: String,
}

impl Unit for OrderNumber {
    fn open(_stage: &str, settings: &str) -> Result<Self, String> {
        let read: serde_json::Value =
            serde_json::from_str(settings).map_err(|why| why.to_string())?;
        let property = read["property"].as_str().ok_or("no property is given")?;
        Ok(Self {
            property: property.to_string(),
        })
    }

    fn apply(&self, call: &mut Call<'_>) -> Result<(), String> {
        let mut text = String::new();
        let read = call.content.read_to_string(&mut text);
        read.map_err(|why| why.to_string())?;
        let number = text.split('|').nth(1).ok_or("it holds no order number")?;
        let handed = call.output.promote(&self.property, Promoted::Text(number));
        handed.map_err(|why| why.to_string())
    }
}

abi::export_unit!(
    OrderNumber,
    capability = Promote,
    unit = "OrderNumber",
    version = (0, 1, 0)
);
