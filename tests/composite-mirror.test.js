import test from 'node:test';
import assert from 'node:assert/strict';
import {createDoorway} from '../packages/phantom-doorways/src/interface.js';
import {createCompositeDoorway} from '../packages/phantom-doorways/src/composite.js';

const leader='1111111111111111',peer='2222222222222222',roomId='room';
function setup(){
 const contexts=[],hints=[];
 const doorways=[0,1].map(()=>createDoorway({discovery:true,open(context){contexts.push(context);context.onOpen();return {announce(){},reconcile(){},sendSignal(){},close(){}};}}));
 const session=createCompositeDoorway({doorways}).open({roomId,peerId:peer,onOpen(){},onDiscovery:hint=>hints.push(hint),onSignal(){}});
 session.announce({roomId,peerId:peer,bootId:'peer',t:2});
 const send=(i,mirror)=>contexts[i].onDiscovery({roomId,leader,mirror,peers:[{hKey:leader,bootId:'leader',roomJoinedAt:1},{hKey:peer,bootId:'peer',roomJoinedAt:2}]});
 return {session,hints,send};
}
test('explicit absent mirror is preserved across merged discovery, not invented from roster',()=>{
 const {session,hints,send}=setup();try{
  send(0,null);send(1,peer);assert.equal(hints.at(-1).leader,leader);assert.equal(hints.at(-1).mirror,null);
  send(0,peer);assert.equal(hints.at(-1).mirror,peer);
 }finally{session.close();}
});
test('committed authority preserves null mirror and takes precedence over discovery hints',()=>{
 const {session,hints,send}=setup();try{
  send(0,peer);session.publishAuthority({syscon1:leader,syscon2:null,epoch:5});send(1,peer);
  assert.equal(hints.at(-1).mirror,null);assert.equal(hints.at(-1).epoch,5);
  session.publishAuthority({syscon1:leader,syscon2:peer,epoch:6});send(0,null);
  assert.equal(hints.at(-1).mirror,peer);assert.equal(hints.at(-1).epoch,6);
 }finally{session.close();}
});
