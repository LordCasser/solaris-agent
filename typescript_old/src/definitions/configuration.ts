import { statSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import type { Channel, ChannelConfiguration, ConfigurationOptions, ConfigurationRange, ConfigurationValues, Provider } from '../types.js';
import type { Input, ResolvedConversationConfig, Snapshot } from '../core/records/records.js';
import { catalogModel, modelParts } from './channels.js';
import { json, ServiceError } from '../util.js';

export type LockedConfiguration = Omit<ChannelConfiguration,'knowledge'> & {
  providers:Record<string,Provider>; knowledge?:Record<string,string>;
};
function invalid():never {throw new ServiceError('invalid-configuration');}
const object=(value:unknown):Record<string,any>=>{if(!value||typeof value!=='object'||Array.isArray(value))invalid();return value as Record<string,any>;};
const only=(value:unknown,names:string[])=>{for(const key of Object.keys(object(value)))if(!names.includes(key))invalid();};
const list=(value:unknown):string[]=>{if(!Array.isArray(value)||value.some(v=>typeof v!=='string'||!v)||new Set(value).size!==value.length)invalid();return value as string[];};
const subset=(value:unknown,allowed:readonly string[])=>{const items=list(value);if(items.some(v=>!allowed.includes(v)))invalid();return items;};
const range=(value:unknown,ceiling:number,floor=1)=>{only(value,['min','max']);const r=value as ConfigurationRange;if(!Number.isSafeInteger(r.min)||!Number.isSafeInteger(r.max)||r.min<floor||r.max<r.min||r.max>ceiling)invalid();};
const number=(value:unknown,r:ConfigurationRange)=>{if(!Number.isSafeInteger(value)||(value as number)<r.min||(value as number)>r.max)invalid();};
const configurations=(base:Snapshot):Record<string,ResolvedConversationConfig>=>'configurations' in base?base.configurations:{generate:{...base.generate,provider:base.provider}};

function skills(directory:string):Record<string,string> {
  if(typeof directory!=='string'||!directory)invalid();
  const result:Record<string,string>=Object.create(null);
  const visit=(path:string,relative:string)=>{
    for(const entry of readdirSync(path,{withFileTypes:true}).sort((a,b)=>a.name<b.name?-1:1)) {
      const full=join(path,entry.name);
      if(entry.isSymbolicLink())continue;
      if(entry.isDirectory())visit(full,relative?`${relative}/${entry.name}`:entry.name);
      else if(entry.isFile()&&entry.name==='SKILL.md') {
        if(!relative)invalid();
        result[relative]=new TextDecoder('utf-8',{fatal:true}).decode(readFileSync(full));
      }
    }
  };
  try {if(!statSync(directory).isDirectory())invalid();visit(directory,'');}catch {invalid();}
  return result;
}

export function lockConfiguration(declaration:ChannelConfiguration,kind:Channel['kind'],base:Snapshot,providers:ReadonlyMap<string,Provider>,readSkills=true):LockedConfiguration {
  only(declaration,['conversations','limits','delegation','knowledge']);
  const result:LockedConfiguration={...json(declaration),providers:{}} as LockedConfiguration;
  const available=configurations(base);
  if(declaration.conversations!==undefined)for(const [selector,options] of Object.entries(object(declaration.conversations))) {
    const role=Object.hasOwn(available,selector)?available[selector]:undefined;if(!role)invalid();
    only(options,['instructions','model','maxOutputTokens','tools']);
    if(options.instructions!==undefined) {
      const choices=Object.entries(object(options.instructions));if(!choices.length)invalid();
      for(const [id,choice] of choices){only(choice,['label','value']);if(!id||typeof choice.value!=='string'||choice.label!==undefined&&typeof choice.label!=='string')invalid();}
    }
    if(options.model!==undefined) {
      const models=list(options.model);if(!models.length)invalid();
      for(const key of models){const provider=providers.get(modelParts(key)[0]);if(!provider)invalid();catalogModel(provider,key);result.providers[key]=provider;}
    }
    if(options.maxOutputTokens!==undefined)range(options.maxOutputTokens,Number.MAX_SAFE_INTEGER);
    if(options.tools!==undefined){if(kind==='generation')invalid();subset(options.tools,role.tools??('tools' in base?base.tools.map(tool=>tool.name):[]));}
  }
  if(declaration.limits!==undefined) {
    only(declaration.limits,kind==='generation'?['timeoutMs']:kind==='interactive'?['timeoutMs','maxModelCalls','maxToolCalls']:['timeoutMs','maxModelCalls','maxToolCalls','maxTransitions']);
    for(const [key,value] of Object.entries(declaration.limits))range(value,(base.limits as any)[key]);
  }
  if(declaration.delegation!==undefined) {
    if(!('delegation' in base)||!base.delegation)invalid();
    only(declaration.delegation,['maxGeneration','maxChildren','targets']);
    for(const [key,value] of Object.entries(declaration.delegation)) {
      if(key==='targets')subset(value,Object.keys(base.delegation!.targets));
      else range(value,(base.delegation as any)[key],key==='maxGeneration'?0:1);
    }
  }
  if(declaration.knowledge!==undefined) {
    only(declaration.knowledge,['directory','ids']);
    if(typeof declaration.knowledge.directory!=='string'||!declaration.knowledge.directory)invalid();
    if(declaration.knowledge.ids!==undefined)list(declaration.knowledge.ids);
    const catalog=readSkills?skills(declaration.knowledge.directory):{};
    const ids=readSkills&&declaration.knowledge.ids!==undefined?subset(declaration.knowledge.ids,Object.keys(catalog)):Object.keys(catalog);
    result.knowledge=Object.fromEntries(ids.map(id=>[id,catalog[id]]));
  }
  return result;
}

export function configurationOptions(policy:LockedConfiguration|undefined):ConfigurationOptions {
  if(!policy)return {};
  const {providers:_providers,knowledge,conversations,...rest}=policy;
  return json({...rest,...(conversations?{conversations:Object.fromEntries(Object.entries(conversations).map(([selector,{instructions,...options}])=>[selector,{...options,...(instructions?{instructions:Object.fromEntries(Object.entries(instructions).map(([id,choice])=>[id,{label:choice.label??id}]))}:{})}]))}:{}),...(knowledge?{knowledge:Object.keys(knowledge)}:{})});
}

export function applyConfiguration(base:Snapshot,values:ConfigurationValues={}):Snapshot {
  only(values,['conversations','limits','delegation','knowledge']);
  const policy=base.configuration;
  only(values,Object.keys(policy??{}).filter(key=>key!=='providers'));
  if(!policy){if(Object.keys(values).length)invalid();return base;}
  const result=json(base),available=configurations(result);
  if(values.conversations!==undefined)for(const [selector,selection] of Object.entries(object(values.conversations))) {
    if(!policy.conversations||!Object.hasOwn(policy.conversations,selector))invalid();
    const options=policy.conversations![selector],role=available[selector];
    only(selection,Object.keys(options));
    if(selection.instructions!==undefined) {
      if(typeof selection.instructions!=='string'||!Object.hasOwn(options.instructions!,selection.instructions))invalid();
      role.instructions=options.instructions![selection.instructions].value;
    }
    if(selection.model!==undefined){if(!options.model!.includes(selection.model))invalid();role.model=selection.model;role.provider=policy.providers[selection.model];}
    if(selection.maxOutputTokens!==undefined){number(selection.maxOutputTokens,options.maxOutputTokens!);role.sampling.maxOutputTokens=selection.maxOutputTokens;}
    if(selection.tools!==undefined){role.tools=subset(selection.tools,options.tools!);}
  }
  if('generate' in result){const {provider,...generate}=available.generate;result.generate=generate;result.provider=provider;}
  if(values.limits!==undefined){only(values.limits,Object.keys(policy.limits??{}));for(const [key,value] of Object.entries(values.limits)){number(value,(policy.limits as any)[key]);if(key!=='maxModelCalls'&&key!=='maxToolCalls')(result.limits as any)[key]=value;}}
  if(values.delegation!==undefined) {
    only(values.delegation,Object.keys(policy.delegation??{}));
    if(!('delegation' in result)||!result.delegation)invalid();
    for(const [key,value] of Object.entries(values.delegation)) {
      if(key==='targets'){const targets=subset(value,policy.delegation!.targets!);result.delegation!.targets=Object.fromEntries(targets.map(name=>[name,result.delegation!.targets[name]]));}
      else{number(value,(policy.delegation as any)[key]);(result.delegation as any)[key]=value;}
    }
  }
  if(values.knowledge!==undefined)for(const id of subset(values.knowledge,Object.keys(policy.knowledge??{})))result.knowledge.push({source:`skill:${id}`,text:policy.knowledge![id]});
  for(const role of Object.values(available)) {
    const model=catalogModel(role.provider,role.model),headroom=role.context?.headroomTokens??result.limits.headroomTokens;
    const available=model.contextTokens-role.sampling.maxOutputTokens-headroom,recent=role.context?.keepRecentTokens??Math.floor(available*0.25);
    if(role.sampling.maxOutputTokens>model.maxOutputTokens||available<=0||recent<=0||recent>=available)invalid();
  }
  return result;
}

export function selectedConfiguration(base:Snapshot,input?:Input):Snapshot {return input?.configuration?applyConfiguration(base,input.configuration):base;}
