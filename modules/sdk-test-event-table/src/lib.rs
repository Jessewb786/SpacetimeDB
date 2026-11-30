use spacetimedb::{ReducerContext, Table};

#[spacetimedb::table(accessor = test_event, public, event)]
pub struct TestEvent {
    pub name: String,
    pub value: u64,
}

#[spacetimedb::table(accessor = test_item, public)]
pub struct TestItem {
    #[primary_key]
    pub id: u64,
    pub value: u64,
}

#[spacetimedb::reducer]
pub fn set_test_item(ctx: &ReducerContext, id: u64, value: u64) {
    if ctx.db.test_item().id().find(id).is_some() {
        ctx.db.test_item().id().update(TestItem { id, value });
    } else {
        ctx.db.test_item().insert(TestItem { id, value });
    }
}

#[spacetimedb::reducer]
pub fn delete_test_item(ctx: &ReducerContext, id: u64) {
    ctx.db.test_item().id().delete(id);
}

#[spacetimedb::reducer]
pub fn emit_test_event(ctx: &ReducerContext, name: String, value: u64) {
    ctx.db.test_event().insert(TestEvent { name, value });
}

#[spacetimedb::reducer]
pub fn emit_multiple_test_events(ctx: &ReducerContext) {
    ctx.db.test_event().insert(TestEvent {
        name: "a".to_string(),
        value: 1,
    });
    ctx.db.test_event().insert(TestEvent {
        name: "b".to_string(),
        value: 2,
    });
    ctx.db.test_event().insert(TestEvent {
        name: "c".to_string(),
        value: 3,
    });
}

#[spacetimedb::reducer]
pub fn rollback_test_event(ctx: &ReducerContext) -> Result<(), String> {
    ctx.db.test_event().insert(TestEvent {
        name: "rolled back".to_string(),
        value: 1,
    });
    Err("rollback event".to_string())
}

/// A no-op reducer that lets us observe a subsequent transaction.
#[spacetimedb::reducer]
pub fn noop(_ctx: &ReducerContext) {}
