import { createAgentServer,defineGenerationChannel } from '../../src/index.js';
const [dataDir,sessionId]=process.argv.slice(2);
const core=await createAgentServer({dataDir,implementationHash:'a'.repeat(64),channels:[defineGenerationChannel({name:'text',version:'1',generate:{model:{endpoint:'primary',modelId:'text'},instructions:'Original instructions',sampling:{maxOutputTokens:256}},readOutput:text=>({text})})],endpoints:[{id:'primary',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'key'},models:[{id:'text',contextTokens:8192,maxOutputTokens:1024}]}],authorize:()=>true,resolveCredential:()=> 'test',protocol:{async *stream(){process.send?.({started:true});await new Promise(()=>{});}}});
const session=await core.createSession({channel:'text',sessionId,principal:{namespace:'test',id:'a',scope:'team'}});
await session.submit({requestId:'q',content:'survives a crash'});
