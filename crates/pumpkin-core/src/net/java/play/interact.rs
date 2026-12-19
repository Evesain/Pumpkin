#[allow(clippy::wildcard_imports)]
use super::*;

impl JavaClient {
    pub(crate) fn handle_interact(
        &self,
        player: &Arc<Player>,
        interact: &SInteract,
        server: &Arc<Server>,
        regions: &mut crate::world::PacketRegions<'_>,
    ) {
        if !player.has_client_loaded() {
            return;
        }
        player.update_last_action_time();
        let entity_id = interact.entity_id;

        let sneaking = interact.sneaking;
        let player_entity = &player.get_entity();
        if player_entity.is_sneaking() != sneaking {
            player_entity.set_sneaking(sneaking);
        }
        let Ok(action) = ActionType::try_from(interact.r#type.0) else {
            self.try_kick(&TextComponent::text("Invalid action type"));
            return;
        };

        // Resolve the target entity for the event
        let world = player_entity.world.load_full();
        let player_target = world.get_player_by_id(entity_id.0);
        let target: Option<Arc<dyn EntityBase>> = player_target
            .as_ref()
            .map(|p| Arc::clone(p) as Arc<dyn EntityBase>)
            .or_else(|| world.get_entity_or_part(entity_id.0));

        if let Some(target) = target {
            if !player.can_interact_with_entity(target.as_ref(), 1.0) {
                return;
            }
            if player.gamemode.load() == GameMode::Spectator {
                player.camera_target_id.store(Some(entity_id.0));
                player.try_send_client_packet(&CSetCamera::new(entity_id));
                return;
            }
            let event = server.plugin_manager.fire_blocking(
                server,
                PlayerInteractEntityEvent::new(
                    player,
                    target,
                    action,
                    interact.target_position,
                    sneaking,
                ),
            );
            if !event.cancelled {
                if event.action == ActionType::Attack
                    && server.advanced_config.pvp.enabled
                    && entity_id.0 == player.entity_id()
                    && event.target.get_entity().entity_id == entity_id.0
                {
                    self.try_kick(&TextComponent::translate_cross(
                        translation::java::MULTIPLAYER_DISCONNECT_INVALID_ENTITY_ATTACKED,
                        translation::java::MULTIPLAYER_DISCONNECT_INVALID_ENTITY_ATTACKED,
                        [],
                    ));
                    return;
                }
                Self::finish_interaction(
                    player,
                    interact,
                    event.target,
                    event.action,
                    server,
                    regions,
                );
            }
        } else {
            // Entity not found
            send_cancellable_blocking! {{
                server;
                PlayerInteractUnknownEntityEvent::new(player, entity_id.0, action);

                'after: {
                    if event.action == ActionType::Attack {
                        error!(
                            "Player id {} interacted with entity id {}, which was not found.",
                            player.entity_id(),
                            event.entity_id
                        );
                        self.try_kick(&TextComponent::translate_cross(translation::java::MULTIPLAYER_DISCONNECT_INVALID_ENTITY_ATTACKED, translation::java::MULTIPLAYER_DISCONNECT_INVALID_ENTITY_ATTACKED, []));
                    }
                }
            }}
        }
    }

    pub(crate) fn finish_interaction(
        player: &Arc<Player>,
        interact: &SInteract,
        target: Arc<dyn EntityBase>,
        action: ActionType,
        server: &Arc<Server>,
        regions: &mut crate::world::PacketRegions<'_>,
    ) {
        if action == ActionType::Attack {
            if server.advanced_config.pvp.enabled {
                Self::finish_attack(player, target, server, regions);
            }
            return;
        }
        if !player.has_client_loaded() || player.gamemode.load() == GameMode::Spectator {
            return;
        }
        let Some(target) = regions.interaction_target(target, action) else {
            return;
        };
        if target.get_entity().is_removed() {
            return;
        }
        if action == ActionType::InteractAt
            && let Some(pos) = interact.target_position
        {
            let mut at_event = crate::plugin::api::events::player::player_interact_at_entity::PlayerInteractAtEntityEvent::new(
                player.clone(),
                target.get_entity().entity_id,
                pos.x,
                pos.y,
                pos.z,
                u8::from(interact.hand.map_or(0, |h| h.0) != 0),
            );
            at_event = server.plugin_manager.fire_blocking(server, at_event);
            if at_event.cancelled {
                return;
            }
        }
        let packet_hand = interact.hand.map_or(0, |hand| hand.0);
        let Ok(hand) = pumpkin_util::Hand::from_packet_id(packet_hand) else {
            return;
        };
        let mut stack = player.inventory().get_stack_in_hand(hand);
        let group = stack
            .get_use_cooldown()
            .and_then(|c| c.cooldown_group.clone())
            .unwrap_or_else(|| stack.item.registry_key.to_string());
        if player.is_on_cooldown(&group) {
            return;
        }
        let before = stack.clone();
        let native_interaction = target.interact_with_hand(player, &mut stack, hand);
        let mut interacted =
            native_interaction.unwrap_or_else(|| target.interact(player, &mut stack));
        let item_id = before.item.id;
        if !interacted {
            interacted = server
                .item_registry
                .use_on_entity(&mut stack, player, target.clone());
        }
        if interacted || !stack.are_equal(&before) {
            player.trigger_interacted_with_entity(target.get_entity(), &before);
        }
        if native_interaction.is_none() && !stack.are_equal(&before) {
            player.increment_stat(StatisticCategory::Used, item_id as i32, 1);
            if before.is_damageable() && stack.is_empty() {
                player.increment_stat(StatisticCategory::Broken, item_id as i32, 1);
                player.world().send_entity_status(
                    player.get_entity(),
                    crate::entity::equipment_break_status(&crate::entity::hand_equipment_slot(
                        hand,
                    )),
                    ActorEventID::None,
                );
            }
        }
        player.inventory().set_stack_in_hand(hand, stack);
    }
}
