pub fn parse_input(input: &str) -> Vec<&str> {
    input.split("\r\n").collect()
}
pub fn format_bulk_string(data: &str) -> String {
    format!("${}\r\n{}\r\n", data.len(), data)
}
pub fn format_simple_string(data: &str) -> String {
    format!("+{}\r\n", data)
}
pub fn null_bulk_string() -> String {
    "$-1\r\n".to_string()
}
pub fn resp_integer(num: i64) -> String {
    format!(":{}\r\n", num)
}
pub fn null_array() -> String {
    "*-1\r\n".to_string()
}
