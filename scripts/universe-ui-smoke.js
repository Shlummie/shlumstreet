async (page) => {
  const errors=[];
  page.on('pageerror',error=>errors.push(error.message));
  const read=path=>page.evaluate(async path=>await(await fetch('/api/'+path)).json(),path);
  const before=await read('settings');
  const usageBefore=(await read('usage')).session.total_tokens;
  const equities=page.getByRole('combobox',{name:'U.S. equities & ETFs universe',exact:true});
  const crypto=page.getByRole('combobox',{name:'Spot crypto universe',exact:true});
  async function save(){
    const response=page.waitForResponse(r=>r.url().endsWith('/api/settings')&&r.request().method()==='PUT');
    await page.getByRole('button',{name:'Save settings',exact:true}).click();
    if(!(await response).ok())throw new Error('Settings save failed');
    await page.getByText('Settings saved. Subsequent jobs use your new selections.',{exact:true}).waitFor();
    await page.waitForFunction(()=>[...document.querySelectorAll('button')].some(button=>button.textContent.includes('Save settings')&&!button.disabled));
  }
  try {
    if(await equities.inputValue()!=='all'||await crypto.inputValue()!=='all')throw new Error('Expanded universe is not the saved default');
    await equities.selectOption('manual');
    await crypto.selectOption('manual');
    await page.getByRole('textbox',{name:'Equity symbols, comma separated',exact:true}).waitFor();
    await page.getByRole('textbox',{name:'Kraken pair IDs, comma separated',exact:true}).waitFor();
    await save();
    const manual=await read('settings');
    if(manual.universe_mode.equities!=='manual'||manual.universe_mode.crypto!=='manual')throw new Error('Universe settings did not persist');
    for(const key of ['models','project_default','equities','crypto','coverage','exploration_level','independent_proposals']){
      if(JSON.stringify(manual[key])!==JSON.stringify(before[key]))throw new Error('Unrelated setting changed: '+key);
    }
  } finally {
    await equities.selectOption(before.universe_mode.equities);
    await crypto.selectOption(before.universe_mode.crypto);
    await save();
  }
  const restored=await read('settings');
  if(JSON.stringify(restored.universe_mode)!==JSON.stringify(before.universe_mode))throw new Error('Saved scope was not restored');
  await page.getByRole('heading',{name:'Instrument universe',exact:true}).scrollIntoViewIfNeeded();
  await page.screenshot({path:'output/playwright/universe-settings.png',fullPage:false});
  await page.getByRole('button',{name:'Data Health',exact:true}).click();
  await page.getByRole('heading',{name:'Universe coverage',exact:true}).waitFor();
  await page.getByRole('columnheader',{name:'Eligible',exact:true}).waitFor();
  const health=await read('data-health');
  if(health.universe.equities.mode!=='all'||health.universe.crypto.mode!=='all')throw new Error('Data Health scope differs from saved settings');
  const inventory=await read('universe/crypto?offset=0&limit=2');
  if(!Array.isArray(inventory.instruments)||inventory.instruments.length>2)throw new Error('Inventory page contract failed');
  const status=await read('status');
  const usageAfter=(await read('usage')).session.total_tokens;
  if(status.session.status!=='paused'||usageBefore!==usageAfter)throw new Error('Verification changed lifecycle or consumed inference');
  if(errors.length)throw new Error(errors.join('\n'));
  return {savedAndRestored:true,mode:restored.universe_mode,coverage:restored.coverage,modelRoutingPreserved:true,universeCoverage:true,inventoryPagination:true,credentials:health.credential_status,session:status.session.status,additionalInferenceTokens:usageAfter-usageBefore,consoleErrors:errors,checked:new Date().toISOString()};
}
