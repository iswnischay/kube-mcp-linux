#!/usr/bin/env node

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';

async function main() {
  const serverUrl = process.argv[2] || process.env.MCP_MCP_URL || 'http://127.0.0.1:3000/mcp';

  console.log('Testing MCP Streamable HTTP Server...\n');
  console.log(`Connecting to ${serverUrl}...`);

  const client = new Client(
    {
      name: 'test-streamable-client',
      version: '1.0.0',
    },
    {
      capabilities: {},
    }
  );

  const transport = new StreamableHTTPClientTransport(new URL(serverUrl));

  try {
    await client.connect(transport);
    console.log('✅ Connected!\n');

    console.log('Listing available tools...');
    const tools = await client.listTools();
    console.log(`\n✅ Found ${tools.tools.length} tools:`);
    for (const tool of tools.tools) {
      console.log(`  - ${tool.name}: ${tool.description}`);
    }

    console.log('\n\nTesting basic_info tool...');
    const result = await client.callTool({
      name: 'basic_info',
      arguments: { ns: 'default', limit: 10 },
    });
    console.log('\n✅ Result:');
    console.log(result.content?.[0]?.text ?? JSON.stringify(result));

    await client.close();
    console.log('\n✅ Test completed successfully!');
    process.exit(0);
  } catch (error) {
    console.error('❌ Error:', error?.message || String(error));
    process.exit(1);
  } finally {
    try {
      await transport.close();
    } catch {
      // ignore
    }
  }
}

main();
