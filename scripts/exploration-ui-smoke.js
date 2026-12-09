async (page) => {
  const errors=[];
  page.on('pageerror',error=>errors.push(error.message));
  const read=path=>page.evaluate(async path=>await(await fetch('/api/'+path)).json(),path);
  const before=await read('settings');
  const usageBefore=(await read('usage')).session.total_tokens;
  const selector=page.getByRole('combobox',{name:'Exploration level',exact:true});
  const independent=page.getByRole('checkbox',{name:'Use two independent proposal contexts for new directions',exact:true});
  async function save(){
    const response=page.waitForResponse(r=>r.url().endsWith('/api/settings')&&r.request().method()==='PUT');
    await page.getByRole('button',{name:'Save settings',exact:true}).click();
    if(!(await response).ok())throw new Error('Settings save failed');
    await page.getByText('Settings saved. Subsequent jobs use your new selections.',{exact:true}).waitFor();
    await page.waitForFunction(()=>[...document.querySelectorAll('button')].some(button=>button.textContent.includes('Save settings')&&!button.disabled));
  }
  let result;
  try {
    await selector.selectOption('aggressive');
    await independent.uncheck();
    await save();
    const changed=await read('settings');
    if(changed.exploration_level!=='aggressive'||changed.independent_proposals!==false)throw new Error('Exploration controls did not persist');
    if(JSON.stringify(changed.models)!==JSON.stringify(before.models)||JSON.stringify(changed.project_default)!==JSON.stringify(before.project_default))throw new Error('Model routing changed');
    result={saved:true,modelRoutingPreserved:true};
  } finally {
    await selector.selectOption(before.exploration_level);
    await independent.setChecked(before.independent_proposals);
    await save();
  }
  const restored=await read('settings');
  if(restored.exploration_level!==before.exploration_level||restored.independent_proposals!==before.independent_proposals)throw new Error('Saved controls were not restored');
  if(await selector.inputValue()!==before.exploration_level||await independent.isChecked()!==before.independent_proposals)throw new Error('Form differs from saved controls');
  await page.getByRole('heading',{name:'Experiment exploration',exact:true}).scrollIntoViewIfNeeded();
  await page.screenshot({path:'output/playwright/exploration-settings.png',fullPage:false});
  await page.getByRole('button',{name:'Experiments',exact:true}).click();
  await page.getByRole('heading',{name:'Proposal research',exact:true}).waitFor();
  const status=await read('status');
  const usageAfter=(await read('usage')).session.total_tokens;
  if(status.session.status!=='paused'||usageAfter!==usageBefore)throw new Error('UI verification changed the research lifecycle or consumed inference');
  if(errors.length)throw new Error(errors.join('\n'));
  return {...result,proposalLedger:true,restored:{exploration_level:before.exploration_level,independent_proposals:before.independent_proposals},session:status.session.status,additionalInferenceTokens:usageAfter-usageBefore,consoleErrors:errors,checked:new Date().toISOString()};
}
