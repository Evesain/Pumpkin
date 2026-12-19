//! Checks that a plugin callback has locked the regions containing the resources it uses.
//!
//! A region owner controls access to its blocks and entities. Handles remember the source
//! object because entities can move and regions can merge or split. Each host call checks
//! the object's current region; use a scheduler task to lock regions that the callback
//! does not already hold. Handles returned from a resource keep the same access checks.

use std::{
    cell::RefCell,
    future::{Future, poll_fn},
    sync::{Arc, Weak},
};

use pumpkin_core::{
    entity::{EntityBase, player::Player},
    world::World,
};
use pumpkin_scheduler::{RegionContext, RegionInvocation, RegionRoute};
use pumpkin_util::math::{position::BlockPos, vector2::Vector2};
use wasmtime::component::Accessor;

use crate::state::PluginHostState;

#[derive(Clone)]
enum Target {
    Unresolved,
    Entity(Weak<dyn EntityBase>),
    Block(Weak<World>, Vector2<i32>),
    BlockUpdate(Weak<World>, BlockPos),
    Area(Weak<World>, Vector2<i32>, Vector2<i32>),
}

/// Identifies the entity or world position used to find a resource's current region.
/// Weak references keep this ownership metadata from extending the target's lifetime.
#[derive(Clone)]
pub struct ResourceOwner(Target);

impl ResourceOwner {
    pub(crate) fn entity(entity: &Arc<dyn EntityBase>) -> Self {
        Self(Target::Entity(Arc::downgrade(entity)))
    }

    pub(crate) fn player(player: &Arc<Player>) -> Self {
        Self::entity(&(player.clone() as Arc<dyn EntityBase>))
    }

    pub(crate) const fn unresolved() -> Self {
        Self(Target::Unresolved)
    }

    pub(crate) fn block(world: &Arc<World>, position: BlockPos) -> Self {
        Self::chunk(world, position.chunk_and_chunk_relative_position().0)
    }

    pub(crate) fn chunk(world: &Arc<World>, chunk: Vector2<i32>) -> Self {
        Self(Target::Block(Arc::downgrade(world), chunk))
    }

    pub(crate) fn block_update(world: &Arc<World>, pos: BlockPos) -> Self {
        Self(Target::BlockUpdate(Arc::downgrade(world), pos))
    }

    pub(crate) fn area(world: &Arc<World>, min: BlockPos, max: BlockPos) -> Self {
        let a = min.chunk_position();
        let b = max.chunk_position();
        Self(Target::Area(
            Arc::downgrade(world),
            Vector2::new(a.x.min(b.x), a.y.min(b.y)),
            Vector2::new(a.x.max(b.x), a.y.max(b.y)),
        ))
    }

    fn resolve(&self) -> wasmtime::Result<(Arc<World>, OwnerRoutes)> {
        let (world, route) = match &self.0 {
            Target::Unresolved => {
                return Err(wasmtime::Error::msg(
                    "Live resource ownership is unavailable; reacquire the resource from its world or entity",
                ));
            }
            Target::Entity(entity) => {
                let entity = entity
                    .upgrade()
                    .ok_or_else(|| wasmtime::Error::msg("Entity is no longer available"))?;
                let base = entity.get_entity();
                if base.is_removed() {
                    return Err(wasmtime::Error::msg("Entity has been removed"));
                }
                let world = base.world.load_full();
                let route = world
                    .regions()
                    .published_region_for_member(base.region_member());
                (world, route)
            }
            Target::Block(world, chunk) => {
                let world = world
                    .upgrade()
                    .ok_or_else(|| wasmtime::Error::msg("World is no longer available"))?;
                let route = world.regions().region_at(*chunk);
                (world, route)
            }
            Target::BlockUpdate(world, pos) => {
                let world = world
                    .upgrade()
                    .ok_or_else(|| wasmtime::Error::msg("World is no longer available"))?;
                // Neighbor updates can reach loaded chunks outside the target chunk.
                let min = BlockPos::new(
                    pos.0.x.saturating_sub(17),
                    pos.0.y,
                    pos.0.z.saturating_sub(17),
                );
                let max = BlockPos::new(
                    pos.0.x.saturating_add(17),
                    pos.0.y,
                    pos.0.z.saturating_add(17),
                );
                let routes = world
                    .regions()
                    .block_update_owners(
                        pos.chunk_position(),
                        min.chunk_position(),
                        max.chunk_position(),
                    )
                    .ok_or_else(|| {
                        wasmtime::Error::msg("A region needed for this block update is unavailable")
                    })?;
                return Ok((world, OwnerRoutes::Many(routes)));
            }
            Target::Area(world, min, max) => {
                let world = world
                    .upgrade()
                    .ok_or_else(|| wasmtime::Error::msg("World is no longer available"))?;
                // All cells must be published. Adjacent cells share an owner,
                // but moving members can still require their original owners.
                let routes = world.regions().owners_in_area(*min, *max).ok_or_else(|| {
                    wasmtime::Error::msg(
                        "Area has unpublished region owners; load its chunks before scheduling",
                    )
                })?;
                return Ok((world, OwnerRoutes::Many(routes)));
            }
        };
        let route =
            route.ok_or_else(|| wasmtime::Error::msg("Resource has no published region owner"))?;
        Ok((world, OwnerRoutes::One(route)))
    }

    /// Locks the target's regions and checks that it has not moved before starting the callback.
    /// Returns an error if the callback would run with locks for an outdated region assignment.
    // ASYNC: Both waiting for the regions and running the plugin callback can suspend.
    pub(crate) async fn run<R>(
        &self,
        work: impl Future<Output = wasmtime::Result<R>>,
    ) -> wasmtime::Result<R> {
        let (world, routes) = match self.resolve() {
            Ok(target) => target,
            Err(error) => {
                // Even another world's retiring owners can be waiting for this
                // callback. Maintenance joins are outside the acquisition graph.
                if RegionContext::current().is_some() {
                    return Err(error);
                }
                let world = match &self.0 {
                    Target::Block(world, _)
                    | Target::BlockUpdate(world, _)
                    | Target::Area(world, ..) => world.upgrade(),
                    Target::Entity(entity) => entity
                        .upgrade()
                        .filter(|entity| !entity.get_entity().is_removed())
                        .map(|entity| entity.get_entity().world.load_full()),
                    Target::Unresolved => None,
                };
                let Some(world) = world else {
                    return Err(error);
                };
                world.level.maintain_regions().await?;
                self.resolve()?
            }
        };
        let owners = routes
            .as_slice()
            .iter()
            .map(|&route| world.regions().owner(route))
            .collect::<Result<Vec<_>, _>>()?;
        pumpkin_scheduler::RegionOwner::run_group(owners, |_| async {
            let (current_world, current_routes) = match self.resolve() {
                Ok(target) => target,
                Err(error) => return Ok(Err(error)),
            };
            if current_world.uuid != world.uuid || current_routes.as_slice() != routes.as_slice() {
                return Ok(Err(wasmtime::Error::msg(
                    "Resource owner changed before admission; retry the task",
                )));
            }
            Ok(work.await)
        })
        .await?
    }

    fn context(&self) -> wasmtime::Result<RegionContext> {
        let (world, routes) = self.resolve()?;
        let context = RegionContext::current().ok_or_else(|| {
            wasmtime::Error::msg("Live resource access requires an owner-routed task")
        })?;
        let mut first = None;
        for &route in routes.as_slice() {
            let selected = context
                .with_region(route, RegionContext::current)?
                .ok_or_else(|| wasmtime::Error::msg("Region operation has finished"))?;
            world.regions().owner(route)?.validate_context(&selected)?;
            if first.is_none() {
                first = Some(selected);
            }
        }
        first.ok_or_else(|| wasmtime::Error::msg("Area has no published region owner"))
    }

    pub(crate) fn validate(&self) -> wasmtime::Result<()> {
        self.context().map(|_| ())
    }
}

enum OwnerRoutes {
    One(RegionRoute),
    Many(Vec<RegionRoute>),
}

impl OwnerRoutes {
    fn as_slice(&self) -> &[RegionRoute] {
        match self {
            Self::One(route) => std::slice::from_ref(route),
            Self::Many(routes) => routes,
        }
    }
}

pub(crate) struct OwnerAccess {
    _world: Arc<World>,
    _invocations: Invocations,
}

enum Invocations {
    One {
        _invocation: RegionInvocation<()>,
    },
    Many {
        _invocations: Vec<RegionInvocation<()>>,
    },
}

pub(crate) fn enter(owner: Option<&ResourceOwner>) -> wasmtime::Result<Option<OwnerAccess>> {
    let Some(owner) = owner else { return Ok(None) };
    let (world, routes) = owner.resolve()?;
    let context = owner.context()?;
    let invoke = |route| {
        context
            .with_region(route, || {
                let selected = RegionContext::current()
                    .ok_or(pumpkin_scheduler::SchedulerError::InactiveRegionContext)?;
                world.regions().owner(route)?.enter(&selected)
            })?
            .map_err(Into::into)
    };
    let invocations = match routes {
        OwnerRoutes::One(route) => Invocations::One {
            _invocation: invoke(route)?,
        },
        OwnerRoutes::Many(routes) => Invocations::Many {
            _invocations: routes
                .into_iter()
                .map(invoke)
                .collect::<wasmtime::Result<_>>()?,
        },
    };
    Ok(Some(OwnerAccess {
        _world: world,
        _invocations: invocations,
    }))
}

thread_local! {
    static RESOURCE_OWNER: RefCell<Option<ResourceOwner>> = const { RefCell::new(None) };
}

struct ParentGuard(Option<ResourceOwner>);

impl Drop for ParentGuard {
    fn drop(&mut self) {
        RESOURCE_OWNER.with(|owner| owner.replace(self.0.take()));
    }
}

pub(crate) fn current_owner() -> Option<ResourceOwner> {
    RESOURCE_OWNER.with(|owner| owner.borrow().clone())
}

pub(crate) fn with_identity<R>(owner: Option<ResourceOwner>, work: impl FnOnce() -> R) -> R {
    let _parent = ParentGuard(RESOURCE_OWNER.with(|current| current.replace(owner)));
    work()
}

pub(crate) fn with_parent<R>(
    owner: Option<ResourceOwner>,
    work: impl FnOnce() -> wasmtime::Result<R>,
) -> wasmtime::Result<R> {
    let context = owner
        .as_ref()
        .map(ResourceOwner::context)
        .transpose()?
        .or_else(RegionContext::current);
    RegionContext::with_optional(context, || {
        let _parent = ParentGuard(RESOURCE_OWNER.with(|current| current.replace(owner)));
        match RegionContext::current() {
            Some(context) => context.execute(work),
            None => work(),
        }
    })
}

pub(crate) async fn with_accessor<R>(
    accessor: &Accessor<PluginHostState>,
    owner: Option<ResourceOwner>,
    work: impl Future<Output = wasmtime::Result<R>>,
) -> wasmtime::Result<R> {
    // Wasm init and metadata run before a plugin or server is attached. They
    // can use local values such as item stacks, but cannot borrow a live region.
    if owner.is_none()
        && accessor.with(|mut host| {
            let state = host.get();
            state.plugin.is_none() && state.server.is_none()
        })
    {
        return RegionContext::scope_optional(None, scope(None, work)).await;
    }
    crate::in_active_context(accessor, scope(owner, work)).await?
}

pub(crate) async fn scope<R>(
    owner: Option<ResourceOwner>,
    work: impl Future<Output = wasmtime::Result<R>>,
) -> wasmtime::Result<R> {
    let context = owner
        .as_ref()
        .map(ResourceOwner::context)
        .transpose()?
        .or_else(RegionContext::current);
    let mut work = std::pin::pin!(work);
    RegionContext::scope_optional(
        context,
        poll_fn(move |cx| {
            let _parent =
                ParentGuard(RESOURCE_OWNER.with(|current| current.replace(owner.clone())));
            work.as_mut().poll(cx)
        }),
    )
    .await
}

#[cfg(test)]
mod tests {
    use crate::{
        pumpkin::plugin::world::{Entity as WitEntity, HostEntity},
        state::PluginHostState,
    };
    use pumpkin_config::{AdvancedConfiguration, BasicConfiguration, TelemetryConfig};
    use pumpkin_core::{
        data::VanillaData,
        entity::{Entity, EntityBase, passive::cow::CowEntity},
        server::Server,
    };
    use pumpkin_data::{dimension::Dimension, entity::EntityType};
    use pumpkin_util::math::vector3::Vector3;
    use std::sync::Arc;
    use wasmtime::{
        Config, Engine, Store,
        component::{HasSelf, Resource},
    };

    type Host = HasSelf<PluginHostState>;

    fn host_store(state: PluginHostState) -> wasmtime::Result<Store<PluginHostState>> {
        let mut config = Config::new();
        config.wasm_component_model(true);
        config.wasm_component_model_async(true);
        config.concurrency_support(true);
        Ok(Store::new(&Engine::new(&config)?, state))
    }

    #[tokio::test]
    async fn bootstrap_can_read_local_items_and_gui_inventories() -> wasmtime::Result<()> {
        use crate::pumpkin::plugin::{
            gui::{HostGui, HostGuiWithStore},
            item_stack::{HostItemStack, HostItemStackWithStore},
            screens::Screen,
        };

        let mut state = PluginHostState::new();
        let stack = HostItemStack::new(&mut state, "minecraft:stone".into(), 3)?;
        let title = state.add(pumpkin_util::text::TextComponent::text("Test"))?;
        let gui = HostGui::new(&mut state, Screen::Generic9x1, title)?;
        host_store(state)?
            .run_concurrent(async |accessor| {
                let copy =
                    <Host as HostItemStackWithStore<PluginHostState>>::clone(accessor, stack)
                        .await?;
                assert_eq!(Host::get_count(accessor, copy).await?, 3);
                Host::get_inventory(accessor, gui).await?;
                Ok(())
            })
            .await?
    }

    async fn regional_server(
        folder: &tempfile::TempDir,
    ) -> Result<Arc<Server>, Box<dyn std::error::Error>> {
        let basic = BasicConfiguration {
            default_level_name: folder.path().to_string_lossy().into_owned(),
            allow_nether: false,
            allow_end: false,
            allow_chat_reports: false,
            ..Default::default()
        };
        let mut advanced = AdvancedConfiguration::default();
        advanced.world.region_tick_scheduler = true;
        advanced.update_checker.enabled = false;
        advanced.networking.java.online_mode = false;
        advanced.networking.bedrock.enabled = false;
        advanced.networking.bedrock.authentication.enabled = false;
        let server = Server::new(
            basic,
            advanced,
            TelemetryConfig::default(),
            VanillaData::default(),
            Vec::new(),
        )
        .await?;
        Ok(server)
    }

    fn simulated_player(
        world: &Arc<pumpkin_core::world::World>,
    ) -> Arc<pumpkin_core::entity::player::Player> {
        use pumpkin_core::{
            entity::player::Player,
            net::{ClientPlatform, GameProfile, PlayerConfig, SimulatedPlayerClient},
        };
        use pumpkin_util::GameMode;

        let profile = GameProfile {
            id: uuid::Uuid::new_v4(),
            name: "Joining".into(),
            properties: Arc::new(Vec::new()).into(),
            profile_actions: None,
        };
        Arc::new(Player::new(
            Arc::new(ClientPlatform::SimulatedPlayer(
                SimulatedPlayerClient::default(),
            )),
            profile,
            PlayerConfig::default(),
            world,
            GameMode::Survival,
        ))
    }

    #[tokio::test]
    async fn login_can_read_the_profile_before_the_player_joins_a_region()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::{events::ToFromWasmEvent, pumpkin::plugin::player::HostPlayer, uuid::UuidExt};
        use pumpkin_core::plugin::events::player::PlayerLoginEvent;
        use pumpkin_util::text::TextComponent;

        let folder = tempfile::tempdir()?;
        let server = regional_server(&folder).await?;
        let world = server.get_world_from_dimension(&Dimension::OVERWORLD);
        let player = simulated_player(&world);
        let id = player.gameprofile.id;
        let mut state = PluginHostState::new();
        state.server = Some(server.clone());
        let login =
            PlayerLoginEvent::new(player, TextComponent::text("Denied")).to_wasm_event(&mut state);
        let resource = || Resource::new_borrow(login.player.rep());
        assert_eq!(HostPlayer::get_name(&mut state, resource())?, "Joining");
        assert_eq!(
            crate::pumpkin::plugin::uuid::Uuid::from_wit(&HostPlayer::get_id(
                &mut state,
                resource()
            )?),
            id
        );
        assert!(HostPlayer::get_position(&mut state, resource()).is_err());
        server.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn player_owner_cannot_sleep_or_read_blocks_in_another_region()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::pumpkin::plugin::{
            player::{HostPlayer, Player},
            world::BlockPos,
        };
        let folder = tempfile::tempdir()?;
        let server = regional_server(&folder).await?;
        let world = server.get_world_from_dimension(&Dimension::OVERWORLD);
        let player = simulated_player(&world);
        world.add_player(&player)?;
        let entity = player.get_entity();
        let pos = entity.pos.load();
        let pose = entity.pose.load();
        let remote = BlockPos {
            x: 8192,
            y: 64,
            z: 8192,
        };
        let cow = CowEntity::new(Entity::new(
            world.clone(),
            Vector3::new(8192.0, 64.0, 8192.0),
            &EntityType::COW,
        ));
        world.add_entity_silent(cow.clone());
        world.level.maintain_regions().await?;
        let route = world
            .regions()
            .published_region_for_member(entity.region_member())
            .ok_or("Missing player owner")?;
        let other = world
            .regions()
            .published_region_for_member(cow.get_entity().region_member())
            .ok_or("Missing cow owner")?;
        assert_ne!(route, other);

        let mut state = PluginHostState::new();
        state.server = Some(server.clone());
        let handle: Resource<Player> = state.add(player.clone())?;
        let borrow = || Resource::new_borrow(handle.rep());
        world
            .regions()
            .owner(route)?
            .run(route, |_| async {
                assert!(HostPlayer::get_position(&mut state, borrow()).is_ok());
                assert!(HostPlayer::reset_block_change(&mut state, borrow(), remote).is_err());
                assert!(HostPlayer::get_mining_speed(&mut state, borrow(), remote).is_err());
                assert!(HostPlayer::can_harvest_block(&mut state, borrow(), remote).is_err());
                assert!(HostPlayer::sleep(&mut state, borrow(), remote).is_err());
                Ok(())
            })
            .await?;
        assert_eq!(entity.pos.load(), pos);
        assert_eq!(entity.pose.load(), pose);
        assert!(!player.is_sleeping());
        server.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn regional_player_commands_are_refused_before_player_access()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::pumpkin::plugin::player::{HostPlayerWithStore, Player};
        let folder = tempfile::tempdir()?;
        let server = regional_server(&folder).await?;
        let world = server.get_world_from_dimension(&Dimension::OVERWORLD);
        let mut state = PluginHostState::new();
        state.server = Some(server.clone());
        let player: Resource<Player> = state.add(simulated_player(&world))?;
        host_store(state)?
            .run_concurrent(async |accessor| {
                let borrow = || Resource::new_borrow(player.rep());
                assert!(!Host::perform_command(accessor, borrow(), "list".into()).await?);
                Host::chat(accessor, borrow(), "/list".into()).await?;
                assert!(
                    Host::chat(accessor, borrow(), "hello".into())
                        .await
                        .is_err()
                );
                Ok::<(), wasmtime::Error>(())
            })
            .await??;
        server.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn nested_requests_cannot_run_another_worlds_maintenance()
    -> Result<(), Box<dyn std::error::Error>> {
        use pumpkin_scheduler::{RegionDomainId, RegionOwner, RegionRoute};
        use pumpkin_util::math::position::BlockPos;
        let folder = tempfile::tempdir()?;
        let server = regional_server(&folder).await?;
        let world = server.get_world_from_dimension(&Dimension::OVERWORLD);
        let point = BlockPos::new(8192, 64, 8192);
        let target = super::ResourceOwner::block(&world, point);
        world.add_entity_silent(CowEntity::new(Entity::new(
            world.clone(),
            point.to_f64(),
            &EntityType::COW,
        )));
        let foreign = RegionOwner::new(
            RegionRoute {
                id: RegionDomainId::new(u64::MAX),
                generation: 1,
            },
            (),
        );
        foreign
            .run(foreign.route(), |_| async {
                assert!(target.run(async { Ok(()) }).await.is_err());
                Ok(())
            })
            .await?;
        assert!(target.resolve().is_err());
        target.run(async { Ok(()) }).await?;
        assert!(target.resolve().is_ok());
        let distant = BlockPos::new(0, 64, 0);
        world.add_entity_silent(CowEntity::new(Entity::new(
            world.clone(),
            distant.to_f64(),
            &EntityType::COW,
        )));
        world.level.maintain_regions().await?;
        assert!(
            super::ResourceOwner::block(&world, distant)
                .resolve()
                .is_ok()
        );
        let disconnected = super::ResourceOwner::area(&world, point, distant);
        assert!(disconnected.run(async { Ok(()) }).await.is_err());
        server.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn empty_world_traces_skip_unpublished_cells_but_reject_nonfinite_rays()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::pumpkin::plugin::world::{HostWorld, World};
        let folder = tempfile::tempdir()?;
        let server = regional_server(&folder).await?;
        let world = server.get_world_from_dimension(&Dimension::OVERWORLD);
        let mut state = PluginHostState::new();
        state.server = Some(server.clone());
        let handle: Resource<World> = state.add(world)?;
        let borrow = || Resource::new_borrow(handle.rep());
        let p = (8192.0, 64.0, 8192.0);
        assert!(HostWorld::ray_trace_blocks(&mut state, borrow(), p, p)?.is_none());
        assert!(HostWorld::ray_trace_block(&mut state, borrow(), p, p, false)?.is_none());
        assert!(HostWorld::ray_trace_entity(&mut state, borrow(), p, p)?.is_none());
        assert!(HostWorld::ray_trace_entities(&mut state, borrow(), p, p)?.is_empty());
        let invalid = (f64::INFINITY, 64.0, 8192.0);
        assert!(HostWorld::ray_trace_block(&mut state, borrow(), invalid, invalid, false).is_err());
        assert!(
            HostWorld::ray_trace_entity(&mut state, borrow(), p, (8193.0, 64.0, 8192.0)).is_err()
        );
        server.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn empty_entity_trace_at_a_region_boundary_skips_the_unloaded_neighbor()
    -> Result<(), Box<dyn std::error::Error>> {
        let folder = tempfile::tempdir()?;
        let server = regional_server(&folder).await?;
        let world = server.get_world_from_dimension(&Dimension::OVERWORLD);
        let cow = CowEntity::new(Entity::new(
            world.clone(),
            Vector3::new(0.0, 64.0, 0.0),
            &EntityType::COW,
        ));
        world.add_entity_silent(cow.clone());
        world.level.maintain_regions().await?;
        let route = world
            .regions()
            .published_region_for_member(cow.get_entity().region_member())
            .ok_or("Missing cow region")?;
        let mut state = PluginHostState::new();
        state.server = Some(server.clone());
        let entity: Resource<WitEntity> = state.add(cow as Arc<dyn EntityBase>)?;
        world
            .regions()
            .owner(route)?
            .run(route, |_| async {
                let mut trace = |distance| {
                    HostEntity::ray_trace_entity(
                        &mut state,
                        Resource::new_borrow(entity.rep()),
                        distance,
                    )
                };
                assert!(matches!(trace(0.0), Ok(None)));
                assert!(trace(1.0).is_err());
                Ok(())
            })
            .await?;
        state.drop(entity)?;
        server.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn dismount_and_eject_require_both_regions() -> Result<(), Box<dyn std::error::Error>> {
        use crate::LockIgnorePoison;

        let folder = tempfile::tempdir()?;
        let server = regional_server(&folder).await?;
        let world = server.get_world_from_dimension(&Dimension::OVERWORLD);
        let cow = |x| -> Arc<dyn EntityBase> {
            CowEntity::new(Entity::new(
                world.clone(),
                Vector3::new(x, 64.0, 8.0),
                &EntityType::COW,
            ))
        };
        let passenger = cow(8.0);
        let vehicle = cow(4104.0);
        world.add_entity_silent(passenger.clone());
        world.add_entity_silent(vehicle.clone());
        world.level.maintain_regions().await?;
        let route = |entity: &Arc<dyn EntityBase>| {
            world
                .regions()
                .published_region_for_member(entity.get_entity().region_member())
                .ok_or("Missing entity owner")
        };
        let rider_region = route(&passenger)?;
        let vehicle_region = route(&vehicle)?;
        assert_ne!(rider_region, vehicle_region);

        // A rider can still belong to its old region until the next directory update.
        *passenger.get_entity().vehicle.lock_ignore_poison() = Some(Arc::downgrade(&vehicle));
        vehicle
            .get_entity()
            .passengers
            .lock_ignore_poison()
            .push(passenger.clone());
        let rider_owner = world.regions().owner(rider_region)?;
        let vehicle_owner = world.regions().owner(vehicle_region)?;
        rider_owner
            .run(rider_region, |_| async {
                crate::entity::set_vehicle(passenger.clone(), None, true);
                assert!(passenger.get_entity().get_vehicle().is_some());
                Ok(())
            })
            .await?;
        vehicle_owner
            .run(vehicle_region, |_| async {
                crate::entity::eject_passengers(vehicle.as_ref(), true);
                assert!(passenger.get_entity().get_vehicle().is_some());
                Ok(())
            })
            .await?;
        pumpkin_scheduler::RegionOwner::run_group(vec![rider_owner, vehicle_owner], |_| async {
            crate::entity::eject_passengers(vehicle.as_ref(), true);
            assert!(passenger.get_entity().get_vehicle().is_none());
            Ok(())
        })
        .await?;
        server.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn host_mutations_require_the_resources_owner() -> Result<(), Box<dyn std::error::Error>>
    {
        let folder = tempfile::tempdir()?;
        let server = regional_server(&folder).await?;
        let world = server.get_world_from_dimension(&Dimension::OVERWORLD);
        assert!(!crate::commands::can_dispatch_command(&server));
        let a = CowEntity::new(Entity::new(
            world.clone(),
            Vector3::new(8.0, 64.0, 8.0),
            &EntityType::COW,
        ));
        let b = CowEntity::new(Entity::new(
            world.clone(),
            Vector3::new(4104.0, 64.0, 8.0),
            &EntityType::COW,
        ));
        world.add_entity_silent(a.clone());
        world.add_entity_silent(b.clone());
        world.level.maintain_regions().await?;
        let mut state = PluginHostState::new();
        state.server = Some(server.clone());
        let a_resource: Resource<WitEntity> = state.add(a.clone() as Arc<dyn EntityBase>)?;
        let b_resource: Resource<WitEntity> = state.add(b.clone() as Arc<dyn EntityBase>)?;
        let velocity = (1.0, 0.0, 0.0);
        assert!(
            HostEntity::set_velocity(&mut state, Resource::new_borrow(a_resource.rep()), velocity)
                .is_err()
        );
        let route = world
            .regions()
            .published_region_for_member(a.get_entity().region_member())
            .ok_or("Missing entity owner")?;
        let owner = world.regions().owner(route)?;
        owner
            .run(route, |_| async {
                assert!(
                    HostEntity::raycast(
                        &mut state,
                        Resource::new_borrow(a_resource.rep()),
                        4096.0,
                        false
                    )
                    .is_err()
                );
                assert!(
                    HostEntity::ray_trace_entity(
                        &mut state,
                        Resource::new_borrow(a_resource.rep()),
                        4096.0
                    )
                    .is_err()
                );
                assert!(
                    HostEntity::get_nearby_entities(
                        &mut state,
                        Resource::new_borrow(a_resource.rep()),
                        4100.0,
                        1.0,
                        1.0
                    )
                    .is_err()
                );
                assert!(
                    HostEntity::get_nearby_entities(
                        &mut state,
                        Resource::new_borrow(a_resource.rep()),
                        1.0,
                        1.0,
                        1.0
                    )
                    .is_ok()
                );
                assert!(
                    HostEntity::set_velocity(
                        &mut state,
                        Resource::new_borrow(a_resource.rep()),
                        velocity
                    )
                    .is_ok()
                );
                assert!(
                    HostEntity::set_velocity(
                        &mut state,
                        Resource::new_borrow(b_resource.rep()),
                        velocity
                    )
                    .is_err()
                );
                Ok(())
            })
            .await?;
        assert_eq!(a.get_entity().velocity.load(), Vector3::new(1.0, 0.0, 0.0));
        assert_eq!(b.get_entity().velocity.load(), Vector3::new(0.0, 0.0, 0.0));
        assert!(
            HostEntity::set_velocity(&mut state, Resource::new_borrow(a_resource.rep()), velocity)
                .is_err()
        );
        state.drop(a_resource)?;
        state.drop(b_resource)?;
        server.shutdown().await;
        Ok(())
    }
}
