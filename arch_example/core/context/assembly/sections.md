# sections.py

条件段计算,纯函数:输入生效工具集与身份参数,输出应渲染的段列表及占位值(end 段需 tools 含 end;coordination 段按 observe/create/message 分别生效;identity 段在委派会话注入)。依赖:仅 prompts 资产与参数;无 I/O、无运行态。

参照:Grow agent 的 prompts/资产与 src/prompt/ 组装器分离;资产见 [prompts/](../prompts/README.md)。
