# turn 记录

一次 conversation 内的处理轮次:出生时固定工具交集与归属(原输入/父 conversation),推进中记录终态竞争的胜负(failed/cancelled/completed),收尾固化消息 position。校验:终态唯一、消息位置单调、与 conversation 归属一致。持久事实,冷重放重建;终审前散落在 session/state 与 channel/*。
