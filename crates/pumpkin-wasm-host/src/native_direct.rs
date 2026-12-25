//! Calling-thread versions of hot native imports that are async in WIT, so the plain direct path
//! does not cover them. `None` means the import has to go through the store's driver.

use std::sync::Arc;

use pumpkin_core::entity::player::Player as ServerPlayer;
use pumpkin_native_wit::try_with_concurrent_data;
use wasmtime::component::Resource;

use crate::{
    RequireServer,
    plugin::WasmPlugin,
    pumpkin::plugin::{item_stack::ItemStack as ItemStackHandle, player::Player},
    state::PluginHostState,
};

/// Reads an item stack that no one else has locked.
fn read_item_stack<R>(
    import_name: &str,
    res: &Resource<ItemStackHandle>,
    read: impl FnOnce(&pumpkin_data::item_stack::ItemStack) -> R,
) -> Option<wasmtime::Result<R>> {
    let stack = try_with_concurrent_data(import_name, |state: &mut PluginHostState| {
        state.get(res).cloned()
    })?;
    match stack.and_then(|stack| stack) {
        // Waiting for the lock is left to the driver, which does not block a thread doing it.
        Ok(stack) => stack.try_lock().ok().map(|stack| Ok(read(&stack))),
        Err(error) => Some(Err(error)),
    }
}

pub fn item_stack_get_count(res: &Resource<ItemStackHandle>) -> Option<wasmtime::Result<u8>> {
    read_item_stack("item-stack.get-count", res, |stack| stack.item_count)
}

pub fn item_stack_get_max_count(res: &Resource<ItemStackHandle>) -> Option<wasmtime::Result<u8>> {
    read_item_stack("item-stack.get-max-count", res, |stack| {
        stack.get_max_stack_size()
    })
}

pub fn item_stack_get_registry_key(
    res: &Resource<ItemStackHandle>,
) -> Option<wasmtime::Result<String>> {
    read_item_stack("item-stack.get-registry-key", res, |stack| {
        stack.item.registry_key.to_string()
    })
}

/// The permission check fires an event that can come back to the calling plugin, so it runs
/// without the store borrowed.
pub fn player_has_permission(
    player: &Resource<Player>,
    node: &str,
) -> Option<wasmtime::Result<bool>> {
    type Borrowed = (
        Arc<ServerPlayer>,
        Arc<pumpkin_core::server::Server>,
        Arc<WasmPlugin>,
    );
    let borrowed = try_with_concurrent_data(
        "player.has-permission",
        |state: &mut PluginHostState| -> wasmtime::Result<Borrowed> {
            Ok((
                state.get(player)?.clone(),
                state.require_server()?.clone(),
                state
                    .plugin
                    .as_ref()
                    .and_then(std::sync::Weak::upgrade)
                    .ok_or_else(|| wasmtime::Error::msg("Plugin instance not available"))?,
            ))
        },
    )?;
    match borrowed.and_then(|borrowed| borrowed) {
        Ok((player, server, plugin)) => plugin
            .store
            .try_in_submitter_chain(|| player.has_permission(&server, node))
            .transpose(),
        Err(error) => Some(Err(error)),
    }
}
