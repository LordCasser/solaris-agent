import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { budgetedChatCompletions, type ModelEvent } from '../src/macro/protocol.js';

test('installed SDK preserves the macro token budget through a reasoning-heavy stream',async t=>{
  let body:Record<string,unknown>={};
  const frame=`data: ${JSON.stringify({choices:[{index:0,delta:{reasoning_content:'private reasoning'},finish_reason:null}]})}\n\n`;
  const transport=frame.repeat(6000);
  assert.ok(Buffer.byteLength(transport)>512*1024);
  const server=createServer(async(req,res)=>{
    let text='';for await(const chunk of req)text+=chunk.toString();body=JSON.parse(text);
    res.writeHead(200,{'content-type':'text/event-stream'});
    res.end(transport+'data: {"choices":[{"index":0,"delta":{"content":"completed"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n');
  });
  t.after(()=>{server.closeAllConnections();return new Promise<void>(resolve=>server.close(()=>resolve()));});
  server.listen(0,'127.0.0.1');await once(server,'listening');
  const address=server.address();assert.ok(address&&typeof address!=='string');
  const events:ModelEvent[]=[];
  for await(const event of budgetedChatCompletions.stream({
    provider:{id:'primary',type:'chat-completions',baseUrl:`http://127.0.0.1:${address.port}/v1`,auth:{scheme:'bearer',credentialRef:'test'},outputLimitField:'max_tokens',models:[{id:'glm-5.3-flash',contextTokens:1000000,maxOutputTokens:131072}]},
    payload:{model:'glm-5.3-flash',messages:[{role:'user',content:'calibrate'}],maxOutputTokens:131072},secret:'test',
  },new AbortController().signal))events.push(event);
  assert.equal(body.max_tokens,131072);assert.equal(body.max_completion_tokens,undefined);
  const result=events.at(-1)!;
  assert.equal(result.type,'result');
  assert.equal(result.text,'completed');
  assert.ok(result.blocks?.some(block=>block.type==='reasoning'&&block.text.includes('private reasoning')));
  assert.equal(result.text.includes('private reasoning'),false);
});
