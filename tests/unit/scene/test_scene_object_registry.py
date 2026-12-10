"""
Integration tests for :class:`arcade.scene.Scene` and
:class:`arcade.object_registry.ObjectRegistry`.

These verify that scene layer lifecycle and level-switch cleanup drive the
registration component correctly, so repeated enter/exit level cycles return
the registry count to its first-run baseline.
"""

import pytest

import arcade
from arcade.object_registry import ObjectRegistry, RegistryCapacityError


def test_scene_owns_a_registry() -> None:
    scene = arcade.Scene()

    assert isinstance(scene.object_registry, ObjectRegistry)
    assert scene.registry is scene.object_registry
    assert len(scene.object_registry) == 0


def test_layer_lifecycle_is_registered_and_unregistered() -> None:
    scene = arcade.Scene()

    first = scene.add_sprite_list("a")
    second = scene.add_sprite_list_before("b", before="a")
    third = scene.add_sprite_list_after("c", after="a")
    registry = scene.object_registry

    assert len(registry) == 3
    assert registry.get(scene._layer_handles["a"]) is first
    assert registry.get(scene._layer_handles["b"]) is second
    assert registry.get(scene._layer_handles["c"]) is third

    handle_a = scene._layer_handles["a"]
    assert scene.remove_sprite_list_by_name("a") is first
    assert len(registry) == 2
    assert not registry.is_registered(handle_a)

    handle_b = scene._layer_handles["b"]
    scene.remove_sprite_list_by_object(second)
    assert len(registry) == 1
    assert not registry.is_registered(handle_b)

    handle_c = scene._layer_handles["c"]
    scene.remove_sprite_list_by_index(0)
    assert len(registry) == 0
    assert not registry.is_registered(handle_c)


def test_repeated_override_keeps_registry_count_stable() -> None:
    scene = arcade.Scene()
    stale_handle = None

    for _ in range(100):
        layer = arcade.SpriteList()
        scene.add_sprite_list("layer", sprite_list=layer)
        assert len(scene.object_registry) == 1
        if stale_handle is not None:
            assert not scene.object_registry.is_registered(stale_handle)
        stale_handle = scene._layer_handles["layer"]

    scene.clear()
    assert len(scene.object_registry) == 0
    assert not scene.object_registry.is_registered(stale_handle)


def test_clear_resets_count_across_level_cycles() -> None:
    scene = arcade.Scene()

    for level in range(50):
        for name in range(10):
            scene.add_sprite_list(f"layer-{name}")
        for _ in range(30):
            scene.object_registry.register(object())

        assert len(scene.object_registry) == 40
        scene.clear()

        assert len(scene.object_registry) == 0
        assert scene.object_registry.epoch == level + 1
        assert scene._layer_handles == {}


def test_fresh_scene_per_level_starts_at_baseline() -> None:
    for _ in range(20):
        scene = arcade.Scene()
        scene.add_sprite_list("main")
        scene.object_registry.register(object())
        assert len(scene.object_registry) == 2

        scene.clear()
        assert len(scene.object_registry) == 0


def test_shared_registry_and_capacity() -> None:
    registry = ObjectRegistry(max_objects=2)
    scene = arcade.Scene(registry=registry)

    scene.add_sprite_list("a")
    scene.add_sprite_list("b")

    with pytest.raises(RegistryCapacityError):
        scene.add_sprite_list("c")

    # A rejected registration must not partially mutate the scene.
    assert len(scene) == 2
    assert "c" not in scene._name_mapping
    assert "c" not in scene._layer_handles
    assert len(registry) == 2

    capped_scene = arcade.Scene(max_registered_objects=1)
    capped_scene.add_sprite_list("only")
    with pytest.raises(RegistryCapacityError):
        capped_scene.add_sprite_list("two")
