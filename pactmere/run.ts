import {runLocalLifecycle} from './implementation/examples/local-lifecycle.ts';
const previousFetch=globalThis.fetch;
globalThis.fetch=()=>Promise.reject(new Error('External network access is disabled in the local reference'));
try {
 const run=await runLocalLifecycle();
 const output=JSON.stringify(run,null,2);
 if(/hvs_[A-Za-z0-9_-]{12,}|hvr_[A-Za-z0-9_-]{12,}|"d"\s*:\s*"/.test(output))throw new Error('Credential output refused');
 if(!Object.values(run.assertions).every(Boolean))throw new Error('Lifecycle assertion failed');
 process.stdout.write(output+'\n');
}finally{globalThis.fetch=previousFetch;}
