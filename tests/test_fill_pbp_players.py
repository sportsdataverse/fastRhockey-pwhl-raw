"""``fill``: only empty fields, only on the listed event types, never when the rows do not line up."""

from pwhl_raw.fill_pbp_players import fill


def _row(event: str, **over):
    return {"event": event, "period_of_game": "1", "time_of_period": "1:00", **over}


def test_only_empty_fields_of_the_listed_events_are_filled():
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


def test_the_second_player_and_the_goalie_going_out_are_filled():
    old = [_row("faceoff", player_id=1, player_two_id=None), _row("hit", player_two_id=None), _row("goalie_change")]
    new = [
        _row("faceoff", player_id=1, player_two_id=2),
        _row("hit", player_two_id=3),
        _row("goalie_change", goalie_id=None, goalie_out_id=4, goalie_out_last="Name"),
    ]
    fill(old, new)
    assert [old[0]["player_two_id"], old[1]["player_two_id"]] == [2, 3]
    assert old[2]["goalie_out_id"] == 4 and old[2]["goalie_out_last"] == "Name"


def test_an_id_of_zero_is_nobody():
    old = [_row("penalty", player_two_id=0, player_id=8), _row("shot", goalie_id="0"), _row("shot", goalie_id=0)]
    new = [_row("penalty", player_two_id=None, player_id=8), _row("shot", goalie_id=None), _row("shot", goalie_id=0)]
    filled = fill(old, new)
    assert old[0]["player_two_id"] is None and old[0]["player_id"] == 8 and old[1]["goalie_id"] is None
    assert old[2]["goalie_id"] == 0  # a parser that still reports 0 changes nothing
    assert filled == {("penalty", "player_two_id (was 0)"): 1, ("shot", "goalie_id (was 0)"): 1}


def test_a_game_whose_rows_moved_is_left_alone():
    old = [_row("blocked_shot", player_two_id=None), _row("hit")]
    assert fill(old, [_row("hit"), _row("blocked_shot", player_two_id=9)]) is None
    assert fill(old, [_row("blocked_shot", player_two_id=9)]) is None
    assert old[0]["player_two_id"] is None
