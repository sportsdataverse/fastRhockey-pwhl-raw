"""``fill``: only empty fields, only on the three event types, never when the rows do not line up."""

from pwhl_raw.fill_pbp_players import fill


def _row(event: str, **over):
    return {"event": event, "period_of_game": "1", "time_of_period": "1:00", **over}


def test_only_empty_fields_of_blocks_and_attempts_are_filled():
    old = [
        _row("blocked_shot", player_two_id=None, player_id=5, x_coord=1.3333),
        _row("shot", player_two_id=None),
        _row("shootout", goal=None, player_id=None),
    ]
    new = [
        _row("blocked_shot", player_two_id=9, player_id=6, x_coord=1.333333),
        _row("shot", player_two_id=9),
        _row("shootout", goal=False, player_id=31),
    ]
    filled = fill(old, new)
    assert old[0]["player_two_id"] == 9 and old[0]["player_id"] == 5 and old[0]["x_coord"] == 1.3333
    assert old[1]["player_two_id"] is None
    assert old[2]["goal"] is False and old[2]["player_id"] == 31
    assert filled == {("blocked_shot", "player_two_id"): 1, ("shootout", "goal"): 1, ("shootout", "player_id"): 1}


def test_a_game_whose_rows_moved_is_left_alone():
    old = [_row("blocked_shot", player_two_id=None), _row("hit")]
    assert fill(old, [_row("hit"), _row("blocked_shot", player_two_id=9)]) is None
    assert fill(old, [_row("blocked_shot", player_two_id=9)]) is None
    assert old[0]["player_two_id"] is None
