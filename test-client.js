#!/usr/bin/env node

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { SSEClientTransport } from '@modelcontextprotocol/sdk/client/sse.js';

async function testMCPServer() {
  console.log('Testing MCP SSE Server...\n');
  
  try {
    // Create client
    const client = new Client(
      {
        name: 'test-client',
        version: '1.0.0',
      },
      {
        capabilities: {},
      }
    );

    const baseUrl = process.env.MCP_URL || 'http://localhost:3000';

    // Connect via SSE
    console.log(`Connecting to ${baseUrl}/sse...`);
    const transport = new SSEClientTransport(
      new URL(`${baseUrl}/sse`)
    );
    
    await client.connect(transport);
    console.log('✅ Connected!\n');

    // List available tools
    console.log('Listing available tools...');
    const tools = await client.listTools();
    console.log(`\n✅ Found ${tools.tools.length} tools:`);
    tools.tools.forEach(tool => {
      console.log(`  - ${tool.name}: ${tool.description}`);
    });

    // Test basic_info
    console.log('\n\nTesting basic_info tool...');
    const result = await client.callTool({
      name: 'basic_info',
      arguments: { ns: 'default', limit: 10 }
    });

    console.log('\n✅ Result:');
    console.log(result.content[0].text);

    // Test a second tool to verify multi-call stability
    console.log('\n\nTesting check_namespace_health tool...');
    const health = await client.callTool({
      name: 'check_namespace_health',
      arguments: { ns: 'default', limit: 10 }
    });
    console.log('\n✅ Result:');
    console.log(health.content[0].text);

    // Close connection
    await client.close();
    console.log('\n✅ Test completed successfully!');
    process.exit(0);
    
  } catch (error) {
    console.error('❌ Error:', error.message);
    console.error(error.stack);
    process.exit(1);
  }
}

testMCPServer();

