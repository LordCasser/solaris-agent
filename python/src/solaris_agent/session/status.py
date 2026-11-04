"""Input and turn status vocabularies shared by session coordination."""

#: 输入记录的投递状态:interactive 的输入只到这里,执行结果归其 turn。
TERMINAL = ("completed", "failed", "cancelled")
FINISHED = TERMINAL + ("discarded",)
SETTLED = FINISHED + ("blocked",)

#: turn 状态:running 为进行中,blocked 是仍占住本轮槽位的检查点。
OPEN_TURNS = ("running", "blocked")
