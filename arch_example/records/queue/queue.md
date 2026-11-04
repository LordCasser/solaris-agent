# interactive 输入队列记录

排队输入是持久业务队列(与许可等待队列分离):FIFO、被接纳 turn 领取或 rewind/停止时丢弃,终态与 position 同批提交。原骨架在 session/ 内隐含,终审显式归位 records。
