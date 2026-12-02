module nats

struct ParsedHeaderBlock {
	headers     map[string]string
	status      int
	description string
}

fn parse_header_block(header_text string) ParsedHeaderBlock {
	mut headers := map[string]string{}
	mut status := 0
	mut description := ''
	for i, line in header_text.split(crlf) {
		clean := line.trim_space()
		if clean == '' {
			continue
		}
		if i == 0 && clean.starts_with('NATS/1.0') {
			parts := clean.split(' ')
			if parts.len >= 2 {
				status = parts[1].int()
			}
			if parts.len > 2 {
				description = parts[2..].join(' ')
			}
			continue
		}
		if clean.contains(':') {
			key := clean.all_before(':').trim_space()
			value := clean.all_after(':').trim_space()
			headers[key] = value
		}
	}
	return ParsedHeaderBlock{
		headers:     headers
		status:      status
		description: description
	}
}
