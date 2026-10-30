import asyncio,json,tempfile
from uuid import uuid4
from solaris_agent import create_agent_server,define_interactive_channel
class Model:
    async def stream(self,request):
        yield {'type':'result','text':'x'*300000,'stop':'stop'}
async def main():
    with tempfile.TemporaryDirectory() as directory:
        core=await create_agent_server(data_dir=directory,channels=[define_interactive_channel(name='chat',version='1',conversation={'model':'model/text','instructions':'answer','sampling':{'maxOutputTokens':100000}})],providers=[{'id':'model','type':'chat-completions','baseUrl':'https://example.invalid/v1','auth':{'scheme':'bearer','credentialRef':'key'},'models':[{'id':'text','contextTokens':1000000,'maxOutputTokens':100000}]}],implementation_hashes={'chat':'a'*64},authorize=lambda *_:True,resolve_credential=lambda *_:'test',protocol=Model())
        try:
            session=await core.create_session(channel='chat',session_id=str(uuid4()),principal={'namespace':'audit','id':'owner','scope':'test'})
            receipt=await session.submit(branch_id=(await session.view())['branch']['branchId'],request_id='r',content='question')
            result=await receipt.wait()
            print(json.dumps({'outcome':result['status'],'code':result.get('code'),'outputLength':len(result.get('output',''))}))
        finally:
            await core.close()
asyncio.run(main())
